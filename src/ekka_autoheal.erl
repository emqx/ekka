%%--------------------------------------------------------------------
%% Copyright (c) 2019 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(ekka_autoheal).

-include_lib("snabbkaffe/include/trace.hrl").

-export([ init/0
        , enabled/0
        , proc/1
        , status/2
        , recovery_plan/2
        , handle_msg/2
        , start_heal_cluster/3
        , start_continue_heal/5
        , continue_heal/4
        , accept_retained_reports/1
        , accept_retained_reports/2
        ]).

-ifdef(TEST).
%% Exported for test-suite access only. Not part of the public API.
-export([heal_node/1]).
-endif.

-record(autoheal, {delay, role, proc, timer}).

-define(PENDING_KEY, {?MODULE, pending}).
-define(RECHECK_REPORTS_KEY, {?MODULE, recheck_reports}).
-define(WORKER_FAILED_KEY, {?MODULE, worker_failed}).
-define(WORKER_KEY, {?MODULE, worker}).
-define(WORKER_LOG, {?MODULE, worker_log}).
-define(RUN_ID, {?MODULE, run_id}).
-define(UNRESOLVED, {?MODULE, unresolved}).
-define(ACCEPTED_REPORTS_KEY, {?MODULE, accepted_reports}).
-define(PLANNER_LOG_KEY, {?MODULE, planner_log}).
-define(DISPATCH_RETRY_LOG, {?MODULE, dispatch_retry_log}).
-define(MAX_DISPATCH_RETRIES_LOGGED, 32).
-define(WAIT_LOG_INTERVAL, 60000).
%% Older workers only subtract exclusions from node lists, so the marker is safe to forward.
-define(REPORTED_HEAL, {?MODULE, reported_heal}).

-type autoheal() :: #autoheal{}.

-export_type([autoheal/0]).

-define(DEFAULT_DELAY, 15000).
-define(LOG(Level, Format, Args),
        logger:Level("Ekka(Autoheal): " ++ Format, Args)).

%% A heal request is re-confirmed (membership view re-read, heal plan recomputed) at most
%% this many times when the membership guard rejects it.
-define(HEAL_ATTEMPTS, 3).

%% A coordinator has time to answer even while it is finishing a planner run.
-define(DISPATCH_TIMEOUT, 12000).

init() ->
    case enabled() of
        {true, Delay} -> #autoheal{delay = Delay};
        false -> undefined
    end.

enabled() ->
    case ekka:env(cluster_autoheal, true) of
        false -> false;
        true  -> {true, ?DEFAULT_DELAY};
        Delay when is_integer(Delay) ->
            {true, Delay}
    end.

%% A partition alone does not mean a repair is running or scheduled.
status(Partitions, Heal) ->
    Mode = case {enabled(), Heal} of
        {false, undefined} -> off;
        {false, #autoheal{proc = undefined, timer = undefined}} -> off;
        {{true, _}, #autoheal{proc = undefined, timer = undefined}} when Partitions =:= [] -> on;
        _ -> healing
    end,
    {Mode, activity(Heal)}.

activity(undefined) -> idle;
activity(#autoheal{proc = Pid, timer = Timer}) ->
    case is_pid(Pid) andalso is_process_alive(Pid) of
        true -> running;
        false when is_reference(Timer) ->
            case erlang:read_timer(Timer) of
                false -> idle;
                Ms -> {scheduled, Ms}
            end;
        false -> idle
    end.

proc(undefined) -> undefined;
proc(#autoheal{proc = Proc}) -> Proc.

handle_msg(Msg, undefined) ->
    ?LOG(error, "Autoheal not enabled! Unexpected msg: ~p", [Msg]), undefined;

handle_msg({report_partition, Node, EventRef}, Autoheal) ->
    case accepted_event(Node, EventRef) of
        true -> Autoheal;
        false ->
            mark_event(Node, EventRef),
            handle_msg({report_partition, Node}, Autoheal)
    end;

handle_msg({report_partition, Node}, Autoheal = #autoheal{proc = undefined, delay = Delay}) ->
    retain_report(Node),
    ensure_planner(Delay, Autoheal);
handle_msg({report_partition, Node}, Autoheal = #autoheal{delay = Delay}) ->
    case get(?WORKER_KEY) of
        dispatch -> ensure_planner(Delay, Autoheal);
        _ ->
            retain_report(Node),
            Autoheal
    end;

handle_msg({retained_reports, Reports, _Receipt}, Autoheal) ->
    handle_msg({retained_reports, Reports}, Autoheal);

handle_msg({retained_reports, Reports}, Autoheal = #autoheal{proc = Proc, delay = Delay}) ->
    retain_reports(Reports),
    case Proc of
        undefined ->
            case is_leader() of
                true -> ensure_planner(0, Autoheal);
                false -> ensure_planner(max(1000, Delay), Autoheal)
            end;
        _ when Reports =:= [] ->
            ensure_planner(Delay, Autoheal);
        _ ->
            Autoheal
    end;

handle_msg({create_splitview, Node}, Autoheal = #autoheal{timer = undefined})
  when Node =:= node() ->
    Autoheal;
handle_msg({create_splitview, Node}, Autoheal = #autoheal{delay = Delay, proc = Proc})
  when Node =:= node(), Proc =/= undefined ->
    ?LOG(info, "Deferring a heal planner run until the heal in progress finishes", []),
    schedule_planner(Delay, Autoheal);
handle_msg({create_splitview, Node}, Autoheal)
  when Node =:= node() ->
    case enabled() of
        false ->
            schedule_planner(max(3000, Autoheal#autoheal.delay), Autoheal);
        {true, _} -> plan_split_view(Autoheal)
    end;

handle_msg(Msg = {create_splitview, _Node}, Autoheal) ->
    ?LOG(critical, "I am not leader, but received : ~p", [Msg]),
    Autoheal;

handle_msg({heal_partition, SplitView}, Autoheal = #autoheal{proc = undefined, delay = Delay}) ->
    %% NOTE: Backward compatibility.
    case SplitView of
        %% No partitions.
        [] -> Autoheal;
        [{_, []}] -> Autoheal;
        %% Partitions.
        SplitView ->
            remember_worker(normal),
            Proc = start_worker(legacy, unknown, fun() -> heal_partition(SplitView, Delay) end),
            Autoheal#autoheal{role = coordinator, proc = Proc}
    end;

handle_msg({heal_cluster, Minority, SplitView}, Autoheal) ->
    case start_heal_cluster(Minority, SplitView, Autoheal) of
        {ok, Autoheal1} ->
            Autoheal1;
        {error, busy} ->
            ?LOG(info, "Ignoring a heal request while another heal is in progress", []),
            Autoheal;
        {error, disabled} ->
            ?LOG(error, "Autoheal is disabled, cannot start a heal", []),
            Autoheal
    end;

handle_msg({continue_heal, Nodes, Excluded, Delay, Attempts}, Autoheal) ->
    case start_continue_heal(Nodes, Excluded, Delay, Attempts, Autoheal) of
        {ok, Autoheal1} ->
            Autoheal1;
        {error, busy} ->
            ?LOG(info, "Ignoring a heal request while another heal is in progress", []),
            Autoheal;
        {error, disabled} ->
            ?LOG(error, "Autoheal is disabled, cannot continue a heal", []),
            Autoheal
    end;

handle_msg({heal_partition, SplitView}, Autoheal = #autoheal{proc = _Proc}) ->
    ?LOG(info, "Ignoring a heal request while another heal is in progress: ~p", [SplitView]),
    Autoheal;

handle_msg({starting_heal, Pid}, Autoheal = #autoheal{proc = Pid}) ->
    remember_worker(normal),
    Autoheal;
handle_msg({worker_failed, Pid, Reason}, Autoheal = #autoheal{proc = Pid}) ->
    erlang:put(?WORKER_FAILED_KEY, {error, Reason}),
    Autoheal;
handle_msg({worker_failed, _Pid, _Reason}, Autoheal) ->
    Autoheal;
handle_msg({'EXIT', Pid, {dispatch_result, Result}}, Autoheal = #autoheal{proc = Pid}) ->
    _ = take_worker(),
    after_dispatch(Result, Autoheal#autoheal{proc = undefined});
handle_msg({dispatch_retry_log, Kind, To, Targets, Time, Elapsed, Result, Reason}, Autoheal) ->
    case log_dispatch_retry(Kind, Targets, {To, Reason}) of
        true -> emit_dispatch(Kind, To, Targets, Time, Elapsed, Result, Reason);
        false -> ok
    end,
    Autoheal;
handle_msg({retry_forward, Leader, Reports, Reason}, Autoheal) ->
    case log_wait({?MODULE, dispatch_wait}, {Leader, Reports, Reason}) of
        true ->
            ?LOG(warning, "event=autoheal_report node=~p leader=~p reporters=~0p result=waiting reason=~p",
                 [node(), Leader, Reports, Reason]);
        false -> ok
    end,
    handle_msg({retry_forward, Reports}, Autoheal);
handle_msg({retry_forward, Reports}, Autoheal = #autoheal{delay = Delay}) ->
    retain_reports(Reports),
    ensure_planner(Delay, Autoheal);
handle_msg({forward_done, Wait}, Autoheal) ->
    case get({?MODULE, dispatch_wait}) of
        Wait -> erase({?MODULE, dispatch_wait});
        _ -> ok
    end,
    Autoheal;
handle_msg({'EXIT', Pid, Reason}, Autoheal = #autoheal{proc = Pid}) ->
    clear_dispatch_wait(),
    finish_worker(Reason, Autoheal);

handle_msg(Msg, Autoheal) ->
    ?LOG(critical, "Unexpected msg: ~p", [Msg, Autoheal]),
    Autoheal.

finish_worker(normal, Autoheal) ->
    Autoheal1 = Autoheal#autoheal{proc = undefined},
    Kind = take_worker(),
    erase(?WORKER_LOG),
    case {Kind, take_worker_failed()} of
        {_, {error, {single_stopped_target, C, Error}}} ->
            recover_after_failed_heal(C, Error, Autoheal1);
        {_, {error, Reason}} ->
            warn_pending_reports(Reason),
            cancel_planner(Autoheal1);
        {handoff, false} ->
            drop_pending("the coordinator restart was handed to a peer"),
            cancel_planner(Autoheal1);
        {{peer_recovery, B}, false} ->
            recheck_after_peer_heal(B, Autoheal1);
        {_, false} ->
            resume_after_heal(Autoheal1)
    end;
finish_worker(Reason, Autoheal) ->
    case erase(?WORKER_LOG) of
        undefined -> ?LOG(critical, "Autoheal process crashed: ~0P", [Reason, 5]);
        Context -> log_worker_finish(Context, {crashed, Reason})
    end,
    _ = take_worker_failed(),
    Idle = Autoheal#autoheal{proc = undefined},
    case take_worker() of
        preparing_heal ->
            schedule_planner(Autoheal#autoheal.delay, Idle);
        _ ->
            warn_pending_reports({worker_exit, Reason}),
            cancel_planner(Idle)
    end.

start_heal_cluster(_Minority, _SplitView, #autoheal{proc = Proc}) when Proc =/= undefined ->
    {error, busy};
start_heal_cluster(_Minority, _SplitView, undefined) ->
    {error, disabled};
start_heal_cluster(Minority, SplitView, Autoheal = #autoheal{delay = Delay}) ->
    case enabled() of
        false -> {error, disabled};
        {true, _} ->
            Monitor = self(),
            remember_worker(preparing_heal),
            Targets = case is_list(Minority) of true -> Minority -- [node()]; false -> unknown end,
            Proc = start_worker(partition, Targets,
                fun() -> heal_cluster(Monitor, Minority, SplitView, Delay) end),
            {ok, Autoheal#autoheal{role = coordinator, proc = Proc}}
    end.

start_continue_heal(_Targets, _Excluded, _Delay, _Attempts, undefined) ->
    {error, disabled};
start_continue_heal(Targets, Excluded, Delay, Attempts,
                    Autoheal = #autoheal{proc = Proc}) ->
    case enabled() of
        false -> {error, disabled};
        {true, _} when Proc =:= undefined ->
            remember_worker(normal),
            Kind = case is_list(Excluded) andalso lists:member(?REPORTED_HEAL, Excluded) of
                true -> reported;
                false -> continuation
            end,
            Worker = start_worker(Kind, Targets,
                fun() -> heal_nodes(Targets, Excluded, Delay, Attempts) end),
            {ok, Autoheal#autoheal{role = coordinator, proc = Worker}};
        {true, _} -> {error, busy}
    end.

%% Running views follow the order of Nodes. Asymmetric views may leave no
%% coordinator candidates, in which case the targets include every member.
-spec recovery_plan([N], [[N]]) -> {[N], [N]} | {} when N :: node() | binary().
recovery_plan(Nodes, RunningViews) when length(Nodes) =:= length(RunningViews) ->
    Valid = fun
        ({Node, Running}) when length(Running) > 0 ->
            lists:member(Node, Running) andalso Running -- Nodes =:= [];
        (_) ->
            false
    end,
    case (is_node_list(Nodes) orelse lists:all(fun is_binary/1, Nodes)) andalso
         length(lists:usort(Nodes)) =:= length(Nodes) andalso
         lists:all(Valid, lists:zip(Nodes, RunningViews)) of
        true ->
            Views = [{lists:sort(Running), Nodes -- Running} || Running <- RunningViews],
            case plan_from_views(Nodes, Views) of
                {Keep, Restart, _SplitView} -> {Keep, Restart};
                {} -> {}
            end;
        false -> {}
    end;
recovery_plan(_, _) ->
    {}.

plan_from_views(Nodes, Views) ->
    ClusterView = lists:zipwith(
        fun(N, {Running, Stopped}) -> {N, Running, Stopped} end,
        Nodes,
        Views
    ),
    MajorityView = lists:sort(fun compare_node_views/2, ClusterView),
    find_heal_plan(find_split_view(MajorityView)).

compare_node_views({_N1, Running1, _}, {_N2, Running2, _}) ->
    Len1 = length(Running1),
    Len2 = length(Running2),
    case Len1 of
        %% Prefer partitions with higher number of surviving nodes.
        L when L > Len2 -> true;
        %% If number of nodes is the same, sort by list of running nodes.
        Len2 -> Running1 < Running2;
        L when L < Len2 -> false
    end.

find_split_view([{_Node, _Running, []} | Views]) ->
    %% Node observes no partitions, ignore.
    find_split_view(Views);
find_split_view([{Node, Running, Partitioned} | Views]) ->
    %% Node observes some nodes as partitioned from it.
    %% These nodes need to be rebooted, and as such they should not be part of split view.
    PViews = [PV || PV = {PN, _, _} <- Views, lists:member(PN, Partitioned)],
    %% Taints are nodes that are connected to the partitioned nodes, that should also be rebooted
    %% to avoid overlapping partitions.
    Taints = lists:append([PRunning || {_, PRunning, _} <- PViews]),
    ViewTainted = {Node, Running -- Taints, lists:usort(Partitioned ++ Taints)},
    % io:format("ViewTainted: ~p~n", [ViewTainted]),
    [ViewTainted | find_split_view(Views -- PViews)];
find_split_view([]) ->
    [].

find_heal_plan([{_Node, R0, P0} | Rest] = SplitView) ->
    %% If we have more than one parition in split view, we need to reboot _all_ of the nodes
    %% in each view's partition (i.e. ⋃(Partitions)) for better safety. But then we need to
    %% find candidates to do it, as ⋃(Running) ∖ ⋃(Partitions).
    {_Nodes, Rs, Ps} = lists:unzip3(Rest),
    URunning = ordsets:union(lists:map(fun ordsets:from_list/1, [R0 | Rs])),
    UPartitions = ordsets:union(lists:map(fun ordsets:from_list/1, [P0 | Ps])),
    {ordsets:subtract(URunning, UPartitions), UPartitions, SplitView};
find_heal_plan([]) ->
    {}.

plan_split_view(Autoheal = #autoheal{delay = Delay}) ->
    case ekka_membership:all_alive() of
        true ->
            case read_plan() of
                {ok, Plan} ->
                    Recheck = erlang:erase(?RECHECK_REPORTS_KEY),
                    plan_after_recheck(Plan, take_pending(), Delay,
                                       cancel_planner(Autoheal), Recheck);
                {error, Reason} ->
                    log_planner_wait({view_unavailable, Reason}),
                    schedule_planner(Delay, Autoheal)
            end;
        {false, Missing} ->
            log_planner_wait({members_unreachable, lists:sort(Missing)}),
            schedule_planner(Delay, Autoheal)
    end.

plan_after_view(Plan, Reports, Delay, Autoheal) ->
    case planner_leader() of
        Leader when Leader =:= node() ->
            plan_heal(Plan, Reports, Delay, Autoheal);
        undefined ->
            log_dispatch_wait(leader_unknown, Reports),
            retain_reports(Reports),
            schedule_planner(Delay, Autoheal);
        Leader ->
            forward_reports(Leader, Reports, Autoheal)
    end.

%% A complete membership view hides the route divergence that the retained reports are
%% about, so those reporters are restarted serially. The normal planner still wins when
%% the view shows a split: the reports were only needed to get here.
plan_heal(Plan, PendingReports, Delay, Autoheal) ->
    case Plan of
        {Candidates = [_ | _], Minority, SplitView} ->
            case pick_coordinator(Candidates) of
                undefined ->
                    log_dispatch_wait(no_coordinator, Minority),
                    retain_reports(PendingReports),
                    schedule_planner(Delay, Autoheal);
                First ->
                    dispatch_heal([First | Candidates -- [First]], Minority, SplitView,
                                  PendingReports, Delay, Autoheal)
            end;
        {[], Cluster, SplitView} ->
            %% It's very unlikely but possible to have empty list of candidates.
            start_heal_or_retry(Cluster, SplitView, PendingReports, Delay, Autoheal);
        {} ->
            heal_reported_nodes(PendingReports, Delay, Autoheal)
    end.

start_heal_or_retry(Minority, SplitView, Pending, Delay, Autoheal) ->
    case start_heal_cluster(Minority, SplitView, Autoheal) of
        {ok, Autoheal1} ->
            Autoheal1;
        {error, Reason} ->
            log_dispatch_wait(Reason, Minority),
            retain_reports(Pending),
            schedule_planner(Delay, Autoheal)
    end.

dispatch_heal([], Minority, _SplitView, Pending, Delay, Autoheal) ->
    log_dispatch_wait(no_coordinator, Minority),
    retain_reports(Pending),
    schedule_planner(Delay, Autoheal);
dispatch_heal([Self | _], Minority, SplitView, Pending, Delay, Autoheal) when Self =:= node() ->
    start_heal_or_retry(Minority, SplitView, Pending, Delay, Autoheal);
dispatch_heal([Coord | Rest], Minority, SplitView, Pending, Delay, Autoheal) ->
    dispatch_worker(fun() ->
        case request_heal(Coord, Minority, SplitView) of
            busy -> {retry_dispatch, [], Minority, SplitView, Pending, Delay};
            retry -> {retry_dispatch, Rest, Minority, SplitView, Pending, Delay};
            Result -> Result
        end
    end, Autoheal).

dispatch_worker(Fun, Autoheal) ->
    remember_worker(dispatch),
    Pid = spawn_link(fun() -> exit({dispatch_result, Fun()}) end),
    Autoheal#autoheal{proc = Pid}.

after_dispatch({retry_dispatch, Rest, Minority, View, Pending, Delay}, Autoheal) ->
    dispatch_heal(Rest, Minority, View, Pending, Delay, Autoheal);
after_dispatch({retry_reported, [], Reports, Delay}, Autoheal) ->
    log_dispatch_wait(no_coordinator, Reports),
    retain_reports(Reports),
    schedule_planner(Delay, Autoheal);
after_dispatch({retry_reported, Candidates, Reports, Delay}, Autoheal) ->
    start_reported_heal(Candidates, Reports, Delay, Autoheal);
after_dispatch(ok, Autoheal) ->
    clear_dispatch_wait(),
    resume_after_heal(Autoheal);
after_dispatch(unknown, Autoheal) ->
    clear_dispatch_wait(),
    drop_pending("the dispatch outcome is unknown"),
    cancel_planner(Autoheal).

request_heal(Coord, Minority, SplitView) ->
    Ref = make_ref(),
    Start = dispatch_start(),
    {Result, Reason, Return} =
        case rpc:call(Coord, ekka_node_monitor, dispatch_heal, [Minority, SplitView, Ref],
                      ?DISPATCH_TIMEOUT) of
            {ok, Ref} -> {accepted, none, ok};
            {error, busy} -> {busy, busy, busy};
            {error, disabled} -> {refused, disabled, retry};
            {error, unavailable} -> {refused, unavailable, retry};
            {badrpc, {'EXIT', {undef, [{ekka_node_monitor, dispatch_heal, _, _} | _]}}} ->
                ekka_node_monitor:cast(Coord, {heal_cluster, Minority, SplitView}),
                {sent, legacy, ok};
            {badrpc, {'EXIT', {noproc, _}}} -> {refused, noproc, retry};
            Error -> {unconfirmed, Error, unknown}
        end,
    log_dispatch(partition, Coord, Minority, Start, Result, Reason),
    Return.

resume_after_heal(Autoheal) ->
    case pending_reports() of
        [] ->
            Autoheal;
        Pending ->
            case planner_leader() of
                Leader when Leader =:= node() ->
                    ?LOG(info, "Heal worker exited; planning again for retained report(s): ~p",
                         [Pending]),
                    schedule_planner(0, Autoheal);
                undefined ->
                    schedule_planner(max(1000, Autoheal#autoheal.delay), Autoheal);
                Leader ->
                    forward_reports(Leader, take_pending(), cancel_planner(Autoheal))
            end
    end.

recheck_after_peer_heal(B, Autoheal) ->
    A = node(),
    {Repeated, Other} = lists:partition(fun(N) -> N =:= A orelse N =:= B end, take_pending()),
    case Repeated of
        [] ->
            retain_reports(Other),
            resume_after_heal(Autoheal);
        _ ->
            Autoheal1 = case planner_leader() of
                Leader when Leader =/= undefined, Leader =/= A, Other =/= [] ->
                    forward_reports(Leader, Other, Autoheal);
                _ ->
                    retain_reports(Other),
                    Autoheal
            end,
            erlang:put(?RECHECK_REPORTS_KEY, {Repeated, undefined}),
            schedule_planner(0, Autoheal1)
    end.

plan_after_recheck(Plan, Pending, Delay, Autoheal, undefined) ->
    plan_after_view(Plan, Pending, Delay, Autoheal);
plan_after_recheck({}, Pending, Delay, Autoheal, {Reports, _}) ->
    ?LOG(warning, "Membership view is complete after peer recovery; partition reports from ~p "
         "only triggered a recheck. Verify cross-node MQTT delivery in both directions.", [Reports]),
    plan_after_view({}, Pending, Delay, Autoheal);
plan_after_recheck({_, _, SplitView} = Plan, Pending, Delay, Autoheal, {Reports, _} = Recheck) ->
    case planner_leader() of
        Leader when Leader =:= node() ->
            ?LOG(warning, "Autoheal on ~p is planning a heal after peer recovery. "
                 "Partition reports from ~0p, split view: ~0p", [Leader, Reports, SplitView]),
            plan_heal(Plan, Pending, Delay, Autoheal);
        undefined ->
            put(?RECHECK_REPORTS_KEY, Recheck),
            case log_wait(?RECHECK_REPORTS_KEY, Reports) of
                true ->
                    ?LOG(warning, "Autoheal on ~p stopped planning after peer recovery because the "
                         "leader is not known yet. Partition reports from ~0p, split view: ~0p",
                         [node(), Reports, SplitView]);
                false -> ok
            end,
            retain_reports(Pending),
            schedule_planner(Delay, Autoheal);
        Leader ->
            ?LOG(warning, "Autoheal on ~p stopped planning after peer recovery because ~p is leader. "
                 "Partition reports from ~0p, split view: ~0p", [node(), Leader, Reports, SplitView]),
            case Pending of
                [] -> Autoheal;
                _ -> forward_reports(Leader, Pending, Autoheal)
            end
    end.

log_planner_wait(Reason) ->
    case {log_wait(?PLANNER_LOG_KEY, Reason), get(?RECHECK_REPORTS_KEY)} of
        {false, _} -> ok;
        {true, {Reports, _}} ->
            ?LOG(warning, "Membership recheck after peer recovery is waiting for a usable view. "
                 "Partition reports from ~0p, reason: ~0p", [Reports, Reason]);
        {true, undefined} ->
            ?LOG(warning, "Autoheal planner is blocked (partition-report retries continue separately): ~0p",
                 [Reason])
    end.

log_wait(Key, Reason) ->
    Now = now_ms(),
    case get(Key) of
        {Reason, Last} when is_integer(Last), Now - Last < ?WAIT_LOG_INTERVAL -> false;
        _ -> put(Key, {Reason, Now}), true
    end.

forward_reports(Leader, Reports, Autoheal) ->
    erase(?DISPATCH_RETRY_LOG),
    Retry = case get({?MODULE, dispatch_wait}) of
        {{Leader, Reports, _}, _} = Wait -> Wait;
        _ -> erase({?MODULE, dispatch_wait}), undefined
    end,
    Monitor = self(),
    spawn(fun() ->
        case deliver_reports(Leader, Reports) of
            {retry, Reason} -> Monitor ! {autoheal, {retry_forward, Leader, Reports, Reason}};
            ok when Retry =/= undefined -> Monitor ! {autoheal, {forward_done, Retry}};
            ok -> ok
        end
    end),
    Autoheal.

deliver_reports(Leader, Reports) ->
    case rpc:call(Leader, ?MODULE, accept_retained_reports, [Reports, undefined], 10000) of
        {ok, Receiver} when is_pid(Receiver) ->
            ?LOG(warning, "event=autoheal_report node=~p leader=~p reporters=~0p result=accepted",
                 [node(), Leader, Reports]);
        {error, Reason} when Reason =:= not_leader orelse Reason =:= disabled orelse
                             Reason =:= unavailable orelse Reason =:= monitor_not_ready ->
            {retry, Reason};
        {badrpc, {'EXIT', {undef, [{?MODULE, accept_retained_reports, _, _} | _]}}} ->
            case legacy_forward(Leader, Reports) of
                ok ->
                    ?LOG(warning, "event=autoheal_report node=~p leader=~p reporters=~0p "
                         "result=sent reason=legacy", [node(), Leader, Reports]);
                {error, monitor_not_ready} ->
                    {retry, monitor_not_ready};
                Error -> warn_forward(Leader, Reports, Error)
            end;
        Error ->
            warn_forward(Leader, Reports, Error)
    end.

warn_forward(Leader, Reports, Reason) ->
    ?LOG(critical, "event=autoheal_report node=~p leader=~p reporters=~0p result=unconfirmed reason=~p "
         "Consumption of partition reports ~0p on ~s is unconfirmed. "
         "Verify cluster membership and cross-node delivery.",
         [node(), Leader, Reports, reason(Reason), Reports, Leader]).

legacy_forward(Leader, Reports) ->
    case rpc:call(Leader, ?MODULE, accept_retained_reports, [Reports], 5000) of
        ok ->
            ok;
        {error, monitor_not_ready} ->
            {error, monitor_not_ready};
        {badrpc, {'EXIT', {undef, [{?MODULE, accept_retained_reports, _, _} | _]}}} ->
            Hints = case Reports of [] -> [node()]; _ -> Reports end,
            lists:foreach(fun(Node) ->
                ekka_node_monitor:cast(Leader, {report_partition, Node})
            end, Hints),
            ok;
        Error ->
            {error, Error}
    end.

accept_retained_reports(Reports) when is_list(Reports) ->
    send_to_monitor({retained_reports, Reports}).

%% New senders use this entry so that delivery is acknowledged only after the
%% receiver has recorded the reports. Keep the receipt argument for compatibility.
accept_retained_reports(Reports, Receipt) when is_list(Reports) ->
    try
        gen_server:call(ekka_node_monitor, {retained_reports, Reports, Receipt}, 9000)
    catch
        exit:{timeout, _} -> {error, timeout};
        exit:{noproc, _} -> {error, monitor_not_ready}
    end.

heal_reported_nodes([], _Delay, Autoheal) ->
    clear_dispatch_wait(),
    ?LOG(warning, "event=autoheal_dispatch node=~p kind=recheck targets=[] result=no_targets "
         "reason=complete_view", [node()]),
    Autoheal;
heal_reported_nodes(Reports, Delay, Autoheal) ->
    Running = ekka_mnesia:running_nodes(),
    Targets = [Node || Node <- Reports, lists:member(Node, Running)],
    case Targets of
        [] ->
            clear_dispatch_wait(),
            ?LOG(warning, "event=autoheal_dispatch node=~p kind=reported targets=[] result=no_targets "
                 "reason=reporters_not_running Retained reporters are no longer running; "
                 "no heal is needed: ~0p", [node(), Reports]),
            Autoheal;
        _ ->
            ?LOG(info, "Membership view is complete; autohealing retained reporters serially: ~p",
                 [Targets]),
            Candidates = [Node || Node <- Running -- Targets, ekka_membership:is_member(Node)],
            start_reported_heal(Candidates, Targets, Delay, Autoheal)
    end.

start_reported_heal([], Reports, Delay, Autoheal) ->
    Peers = Reports -- [node()],
    case Peers of
        [] ->
            clear_dispatch_wait(),
            ?LOG(error, "event=autoheal_dispatch node=~p kind=handoff targets=~0p result=failed "
                 "reason=no_peer No peer is available to take over this node's restart", [node(), Reports]),
            Autoheal;
        _ ->
            ?LOG(info, "Healing retained reporters ~p before handing off this node's restart",
                 [Peers]),
            remember_worker(handoff),
            Proc = start_worker(handoff, Peers, fun() -> heal_peers_then_handoff(Peers, Delay) end),
            Autoheal#autoheal{role = coordinator, proc = Proc}
    end;
start_reported_heal(Candidates, Reports, Delay, Autoheal) ->
    case pick_coordinator(Candidates) of
        undefined ->
            log_dispatch_wait(no_coordinator, Reports),
            retain_reports(Reports),
            schedule_planner(Delay, Autoheal);
        Coordinator when Coordinator =:= node() ->
            handle_msg({continue_heal, Reports, [?REPORTED_HEAL], Delay, ?HEAL_ATTEMPTS}, Autoheal);
        Coordinator ->
            ?LOG(info, "Delegating the reported-node heal to ~s: ~p", [Coordinator, Reports]),
            dispatch_worker(fun() ->
                case request_handoff(Coordinator, Reports, [?REPORTED_HEAL], Delay, ?HEAL_ATTEMPTS) of
                    unavailable -> {retry_reported, Candidates -- [Coordinator], Reports, Delay};
                    ok -> ok;
                    {error, _} -> unknown
                end
            end, Autoheal)
    end.

heal_peers_then_handoff(Peers, Delay) ->
    case heal_peers(Peers, Delay) of
        ok ->
            handoff_coordinator(lists:reverse(Peers), Peers, Delay);
        {error, Failure} = Error ->
            ?LOG(critical, "Cannot hand off this node's restart after a failed peer heal: ~p. "
                           "Waiting for a new partition event.", [Failure]),
            Error
    end.

heal_peers([], _Delay) ->
    ok;
heal_peers([Peer | Rest], Delay) ->
    case heal_peer(Peer, Delay, ?HEAL_ATTEMPTS) of
        ok -> heal_peers(Rest, Delay);
        Error -> {error, {Peer, Error}}
    end.

heal_peer(Peer, Delay, Attempts) ->
    Result = heal_node(Peer),
    case Attempts > 1 andalso retryable(Result) of
        true ->
            timer:sleep(Delay),
            heal_peer(Peer, Delay, Attempts - 1);
        false ->
            Result
    end.

handoff_coordinator([], _Peers, _Delay) ->
    ?LOG(critical, "No healed peer can take over this node's restart. "
                   "Waiting for a new partition event.", []),
    {error, no_handoff_peer};
handoff_coordinator([Peer | Rest], Peers, Delay) ->
    ?LOG(info, "Requesting the restart of this node on ~s after healing ~p", [Peer, Peers]),
    Args = [[node()], [?REPORTED_HEAL | Peers], Delay, ?HEAL_ATTEMPTS],
    case request_handoff(Peer, Args, ?HEAL_ATTEMPTS) of
        ok ->
            ?LOG(info, "Handoff request for this node's restart was sent to ~s", [Peer]),
            handed_off;
        monitor_not_ready ->
            %% Only the handoff worker waits. Try the other healed peers as well.
            timer:sleep(1000),
            StillRunning = ekka_mnesia:running_nodes(),
            Candidates = [N || N <- Rest ++ [Peer], lists:member(N, StillRunning)],
            handoff_coordinator(Candidates, Peers, Delay);
        unavailable ->
            handoff_coordinator(Rest, Peers, Delay);
        {error, _} = Error ->
            Error
    end.

request_handoff(Coordinator, Targets, Excluded, Delay, Attempts) ->
    case request_handoff(Coordinator, [Targets, Excluded, Delay, Attempts], ?HEAL_ATTEMPTS) of
        monitor_not_ready -> unavailable;
        Result -> Result
    end.

request_handoff(Coordinator, [Targets | _] = Args, Tries) ->
    Start = dispatch_start(),
    Reply = rpc:call(Coordinator, ?MODULE, continue_heal, Args, 10000),
    {Result, Reason, Return} = case Reply of
        ok -> {accepted, none, ok};
        {error, busy} -> {busy, busy, unavailable};
        {error, disabled} -> {refused, disabled, unavailable};
        {error, unavailable} -> {refused, unavailable, unavailable};
        {error, monitor_not_ready} -> {waiting, monitor_not_ready, monitor_not_ready};
        {badrpc, {'EXIT', {undef, [{?MODULE, continue_heal, _, _} | _]}}} ->
            {refused, unsupported, unavailable};
        {badrpc, {'EXIT', {noproc, _}}} -> {refused, noproc, unavailable};
        _ -> {unconfirmed, Reply, {error, Reply}}
    end,
    log_dispatch(handoff, Coordinator, Targets, Start, Result, Reason),
    case Return of
        monitor_not_ready when Tries > 1 ->
            %% The peer explicitly declined the handoff, so resending is safe.
            timer:sleep(1000),
            request_handoff(Coordinator, Args, Tries - 1);
        _ -> Return
    end.

dispatch_start() ->
    {erlang:system_time(microsecond), now_ms()}.

log_dispatch_wait(Reason, Targets) ->
    case log_wait({?MODULE, dispatch_wait}, {Reason, Targets}) of
        true ->
            ?LOG(warning, "event=autoheal_dispatch node=~p targets=~0p result=waiting reason=~p "
                 "Cannot start a heal on this node; retrying", [node(), Targets, Reason]);
        false -> ok
    end.

clear_dispatch_wait() ->
    erase({?MODULE, dispatch_wait}),
    erase(?DISPATCH_RETRY_LOG).

%% Candidates can alternate across dispatch workers. Keep one bounded window per plan.
log_dispatch_retry(Kind, Targets, Block) ->
    Now = now_ms(),
    Recent = case get(?DISPATCH_RETRY_LOG) of
        {Kind, Targets, Seen} ->
            maps:filter(fun(_, Last) -> Now - Last < ?WAIT_LOG_INTERVAL end, Seen);
        _ -> #{}
    end,
    case is_map_key(Block, Recent) orelse map_size(Recent) >= ?MAX_DISPATCH_RETRIES_LOGGED of
        true -> false;
        false -> put(?DISPATCH_RETRY_LOG, {Kind, Targets, Recent#{Block => Now}}), true
    end.

log_dispatch(Kind, To, Targets, {Time, Start}, Result, Reason)
  when Result =:= waiting; Result =:= busy; Result =:= refused ->
    send_to_monitor({dispatch_retry_log, Kind, To, Targets, Time, now_ms() - Start, Result, Reason});
log_dispatch(Kind, To, Targets, {Time, Start}, Result, Reason) ->
    emit_dispatch(Kind, To, Targets, Time, now_ms() - Start, Result, Reason).

emit_dispatch(Kind, To, Targets, Time, Elapsed, Result, Reason) ->
    {Level, Text} = case {Kind, Result} of
        {partition, unconfirmed} ->
            {critical, " Unconfirmed heal; waiting for a new partition event"};
        {handoff, unconfirmed} ->
            {critical, " Unconfirmed autoheal handoff. Waiting for a new partition event."};
        _ -> {warning, ""}
    end,
    ?LOG(Level, "event=autoheal_dispatch node=~p kind=~p to=~p targets=~0p result=~p "
         "reason=~p started_at_us=~p elapsed_ms=~p~s",
         [node(), Kind, To, Targets, Result, reason(Reason), Time, Elapsed, Text]).

pick_coordinator(Candidates) ->
    case lists:member(node(), Candidates) of
        true -> node();
        false -> ekka_membership:coordinator(Candidates)
    end.

heal_cluster(Monitor, Minority, SplitView, Delay) ->
    ?tp(critical, "Healing cluster partition", #{
        node => node(),
        run_id => get(?RUN_ID),
        need_reboot => Minority,
        split_view => SplitView
    }),
    %% Signals from this worker reach the monitor before its exit signal.
    Monitor ! {autoheal, {starting_heal, self()}},
    Targets = Minority -- [node()],
    case Targets of
        [C] -> heal_nodes(Targets, [], Delay, ?HEAL_ATTEMPTS, C);
        _ -> heal_nodes(Targets, Delay, ?HEAL_ATTEMPTS)
    end.

recover_after_failed_heal(C, Error, Autoheal) ->
    Reports = take_pending(),
    warn_pending_reports([{C, Error}], Reports),
    Cancelled = cancel_planner(Autoheal),
    A = node(),
    case {lists:member(A, Reports), Reports -- [A, C]} of
        {true, [B]} -> start_peer_recovery(B, C, Cancelled);
        _ ->
            ?LOG(warning, "Autoheal on ~p skipped peer recovery after ~p stopped. "
                 "Expected reports from the coordinator and exactly one surviving peer, got ~0p.",
                 [A, C, Reports]),
            Cancelled
    end.

start_peer_recovery(B, C, Autoheal = #autoheal{delay = Delay}) ->
    Nodes = lists:sort([node(), B, C]),
    case matches_recovery_members(Nodes) of
        true ->
            ?LOG(warning, "Waiting for connectivity to heal ~s from ~s after ~s stopped",
                 [B, node(), C]),
            %% Keep new reports separate from the reports that selected this peer.
            remember_worker({peer_recovery, B}),
            Proc = start_worker(peer_recovery, [B], fun() -> recover_peer(B, C, Nodes, Delay) end),
            Autoheal#autoheal{role = coordinator, proc = Proc};
        false -> Autoheal
    end.

matches_recovery_members(Nodes) ->
    try lists:sort(ekka_mnesia:cluster_nodes(all)) of
        Nodes -> true;
        Members ->
            ?LOG(warning, "Autoheal on ~p skipped peer recovery due to a membership mismatch. "
                 "Expected members: ~0p, current members: ~0p.", [node(), Nodes, Members]),
            false
    catch
        Class:Reason ->
            ?LOG(warning, "Cannot read membership for peer recovery (~0p). "
                 "Administrator intervention is required.", [{Class, Reason}]),
            false
    end.

recover_peer(B, C, Nodes, Delay) ->
    A = node(),
    case wait_for_peer_recovery(B, C, Nodes, Delay) of
        {ok, AView, BView} ->
            ?LOG(warning, "Autoheal on ~p is requesting a heal of ~p after ~p stopped. "
                 "Coordinator and peer membership views (running, stopped): ~0p, ~0p.",
                 [A, B, C, AView, BView]),
            case heal_node(B) of
                ok ->
                    ?LOG(warning, "Heal of ~s by ~s confirmed. The administrator can restart ~s.",
                         [B, A, C]),
                    ok;
                {error, Reason} = Error ->
                    ?LOG(warning, "Heal of ~s by ~s failed after ~s stopped (~0p). "
                         "Administrator intervention is required.", [B, A, C, Reason]),
                    Error;
                Unknown ->
                    ?LOG(warning, "Heal of ~s by ~s was not confirmed after ~s stopped (~0p). "
                         "Administrator intervention is required.", [B, A, C, Unknown]),
                    {error, {unconfirmed_peer_heal, B, Unknown}}
            end;
        {error, Reason} = Error ->
            ?LOG(warning, "Cannot heal ~s from ~s after ~s stopped (~0p). "
                 "Administrator intervention is required.", [B, A, C, Reason]),
            Error
    end.

wait_for_peer_recovery(B, C, Nodes, Delay) ->
    Status = case enabled() of
                 false -> {error, autoheal_disabled};
                 {true, _} -> peer_recovery_status(B, C, Nodes)
             end,
    case Status of
        {wait, Reason} ->
            case log_wait({?MODULE, peer_wait}, Reason) of
                true ->
                    ?LOG(warning, "Autoheal on ~p is waiting to heal ~p after ~p stopped. Reason: ~p.",
                         [node(), B, C, Reason]);
                false -> ok
            end,
            timer:sleep(Delay),
            wait_for_peer_recovery(B, C, Nodes, Delay);
        {ok, _, _} = Ready ->
            case enabled() of
                false -> {error, autoheal_disabled};
                {true, _} -> Ready
            end;
        Result -> Result
    end.

peer_recovery_status(B, C, Nodes) ->
    AView = ekka_mnesia:cluster_view(),
    case check_recovery_view(node(), C, Nodes, AView) of
        ok ->
            case rpc:call(B, ekka_mnesia, cluster_view, [], 5000) of
                {badrpc, nodedown} -> {wait, {peer_view_unavailable, nodedown}};
                {badrpc, timeout} -> {wait, {peer_view_unavailable, timeout}};
                BView ->
                    case check_recovery_view(B, C, Nodes, BView) of
                        ok -> {ok, AView, BView};
                        Other -> Other
                    end
            end;
        Other -> Other
    end.

check_recovery_view(Node, C, Nodes, {_Running, Stopped} = View) ->
    case valid_view(Node, View, Nodes) of
        true ->
            case lists:member(C, Stopped) of
                true -> ok;
                %% The stop reply can arrive before this replica learns that C is down.
                false -> {wait, {stopped_node_still_running, Node, C}}
            end;
        false -> {error, {invalid_peer_recovery_view, Node, View}}
    end;
check_recovery_view(Node, _C, _Nodes, View) ->
    {error, {invalid_peer_recovery_view, Node, View}}.

heal_partition([{Nodes, []} | _] = SplitView, Delay) ->
    %% Symmetric partition.
    ?LOG(info, "Healing partition: ~p", [SplitView]),
    heal_nodes(Nodes -- [node()], Delay, ?HEAL_ATTEMPTS);
heal_partition([{Majority, Minority}, {Minority, Majority}] = SplitView, Delay) ->
    %% Symmetric partition.
    ?LOG(info, "Healing partition: ~p", [SplitView]),
    heal_nodes(Minority, Delay, ?HEAL_ATTEMPTS).

heal_nodes(Nodes, Delay, Attempts) ->
    heal_nodes(Nodes, [], Delay, Attempts).

heal_nodes(Nodes, Excluded, Delay, Attempts) ->
    heal_nodes(Nodes, Excluded, Delay, Attempts, undefined).

heal_nodes([], _, _, _, _) -> no_targets;
heal_nodes(Nodes, Excluded, Delay, Attempts, RecoveryTarget) ->
    Results = case lists:member(?REPORTED_HEAL, Excluded) of
        true -> heal_reporters(Nodes, []);
        false -> [{Node, heal_node(Node)} || Node <- Nodes]
    end,
    settle_heal_results(Results, Excluded, Delay, Attempts, RecoveryTarget).

heal_reporters([], Results) ->
    lists:reverse(Results);
heal_reporters([Node | Rest], Results) ->
    Result = heal_node(Node),
    Next = [{Node, Result} | Results],
    case Result of
        ok -> heal_reporters(Rest, Next);
        %% A refused admission has not stopped this broker.
        {error, {guard_refused, _}} -> heal_reporters(Rest, Next);
        _ ->
            ?LOG(warning, "Stopping the reported-node heal after ~p returned ~0p; remaining: ~0p",
                 [Node, failure_tags(Result, 5), Rest]),
            {error, {reported_heal_stopped, lists:reverse(Next), Rest}}
    end.

settle_heal_results({error, _} = Stopped, _Excluded, _Delay, _Attempts, _RecoveryTarget) ->
    Stopped;
settle_heal_results([{C, {error, {application_restart_failed, {listener_retry_failed, _}}} = Error}],
                    _Excluded, _Delay, _Attempts, C) ->
    {error, {single_stopped_target, C, Error}};
settle_heal_results(Results, Excluded, Delay, Attempts, RecoveryTarget) ->
    case lists:partition(fun({_, Result}) -> retryable(Result) end, Results) of
        {[], Settled} ->
            case [{Node, Result} || {Node, Result} <- Settled, Result =/= ok] of
                [] -> ok;
                Failed -> {error, Failed}
            end;
        {Failed, Settled} ->
            %% A later retry can finish successfully without replaying these failures.
            case [N || {N, R} <- Settled, R =/= ok] of
                [] -> ok;
                Nodes -> put(?UNRESOLVED, Nodes ++ unresolved())
            end,
            DoNotReplay = [Node || {Node, _} <- Settled] ++ Excluded,
            %% The peer recovery is only safe when no other target was called.
            NextTarget = case Results of [{RecoveryTarget, _}] -> RecoveryTarget; _ -> undefined end,
            retry_heal({Failed, DoNotReplay, NextTarget}, Delay, Attempts - 1)
    end.

retry_heal({Failed, _Excluded, _RecoveryTarget}, _Delay, 0) ->
    ?LOG(error, "Autoheal stopped retrying, nodes still not restarted: ~p. "
                "Inspect the logs on the affected nodes. A new partition event re-triggers "
                "autoheal.", [Failed]),
    {error, Failed};
retry_heal(State = {Failed, Excluded, RecoveryTarget}, Delay, Attempts) ->
    timer:sleep(Delay),
    case read_plan() of
        {ok, {Candidates, Minority, _SplitView}} ->
            dispatch_retry(Candidates, Minority, Excluded, Delay, Attempts, RecoveryTarget);
        {ok, {}} ->
            case lists:member(?REPORTED_HEAL, Excluded) of
                true ->
                    heal_nodes([Node || {Node, _} <- Failed], Excluded, Delay, Attempts);
                false ->
                    no_targets
            end;
        {error, Reason} ->
            ?LOG(warning, "Could not re-read the cluster view to retry autoheal: ~p", [Reason]),
            retry_heal(State, Delay, Attempts - 1)
    end.

dispatch_retry(Candidates, Minority, Excluded, Delay, Attempts, RecoveryTarget) ->
    Targets = Minority -- Excluded,
    case {Targets, lists:member(node(), Minority), pick_coordinator(Candidates)} of
        {[], _, _} ->
            no_targets;
        {_, true, undefined} ->
            heal_nodes(Targets -- [node()], Excluded, Delay, Attempts, RecoveryTarget);
        {_, true, Coordinator} ->
            case request_handoff(Coordinator, Targets, Excluded, Delay, Attempts) of
                ok -> handed_off;
                unavailable ->
                    heal_nodes(Targets -- [node()], Excluded, Delay, Attempts, RecoveryTarget);
                Result ->
                    Result
            end;
        _ ->
            heal_nodes(Targets -- [node()], Excluded, Delay, Attempts, RecoveryTarget)
    end.

continue_heal(Targets, Excluded, Delay, Attempts) ->
    try
        case erlang:function_exported(ekka_node_monitor, continue_heal, 4) of
            true -> ekka_node_monitor:continue_heal(Targets, Excluded, Delay, Attempts);
            false -> {error, unavailable}
        end
    catch
        exit:{timeout, _} -> {error, timeout};
        exit:{noproc, _} -> {error, monitor_not_ready}
    end.

send_to_monitor(Message) ->
    case whereis(ekka_node_monitor) of
        undefined -> {error, monitor_not_ready};
        Monitor ->
            Monitor ! {autoheal, Message},
            ok
    end.

%% Only a refusal that happened before the membership change started and is known to be
%% transient can be retried. Any other error means the change may have started or its
%% outcome is unknown (a badrpc or a failure after the stop/start). Replaying it
%% could stop the peer again.
retryable({error, {guard_refused, Reason}}) -> ekka_mnesia:transient_refusal(Reason);
retryable(_) -> false.

read_plan() ->
    Nodes = lists:sort(ekka_mnesia:cluster_nodes(all)),
    case rpc:multicall(Nodes, ekka_mnesia, cluster_view, [], 30000) of
        {Views, []} when length(Views) =:= length(Nodes) ->
            case [N || {N, View} <- lists:zip(Nodes, Views), not valid_view(N, View, Nodes)] of
                [] -> {ok, plan_from_views(Nodes, Views)};
                Invalid -> {error, {invalid_cluster_views, Invalid}}
            end;
        {_Views, BadNodes} ->
            {error, {cluster_view_unavailable, BadNodes}}
    end.

%% Every view must cover exactly the planner's members: no missing, extra, or
%% duplicate nodes. Otherwise a partial view could be mistaken for a split.
valid_view(Node, {Running, Stopped}, Nodes) ->
    is_node_list(Running) andalso is_node_list(Stopped) andalso
        lists:member(Node, Running) andalso
        ordsets:is_disjoint(ordsets:from_list(Running), ordsets:from_list(Stopped)) andalso
        lists:sort(Running ++ Stopped) =:= Nodes;
valid_view(_, _, _) ->
    false.

is_node_list([Node | Rest]) when is_atom(Node) -> is_node_list(Rest);
is_node_list([]) -> true;
is_node_list(_) -> false.

remember_worker(Kind) ->
    _ = erlang:erase(?WORKER_FAILED_KEY),
    erlang:put(?WORKER_KEY, Kind).

take_worker() ->
    case erlang:erase(?WORKER_KEY) of
        {peer_recovery, _} = Recovery -> Recovery;
        {Kind, _Targets} -> Kind;
        Kind -> Kind
    end.

warn_pending_reports(Reason) ->
    warn_pending_reports(Reason, take_pending()).

warn_pending_reports(_Reason, []) -> ok;
warn_pending_reports(Reason, Reporters) ->
    ?LOG(warning,
         "Autoheal on ~p failed (~0p) with pending partition reports from ~p. "
         "Verify cross-node MQTT delivery in both directions for subscriptions "
         "on the affected nodes after connectivity is restored.",
         [node(), Reason, Reporters]).

drop_pending(Reason) ->
    case take_pending() of
        [] ->
            ok;
        Dropped ->
            ?LOG(warning, "Dropping retained partition report(s) because ~s: ~p",
                 [Reason, Dropped])
    end.

schedule_planner(Delay, Autoheal) ->
    _ = ensure_cancel_timer(Autoheal#autoheal.timer),
    TRef = ekka_node_monitor:run_after(Delay, {autoheal, {create_splitview, node()}}),
    Autoheal#autoheal{timer = TRef}.

%% A new report joins the pending set but must not postpone an already armed planner.
ensure_planner(Delay, Autoheal = #autoheal{timer = undefined}) ->
    schedule_planner(Delay, Autoheal);
ensure_planner(_Delay, Autoheal) ->
    Autoheal.

is_leader() ->
    planner_leader() =:= node().

%% Planning follows the leader only once every schema member is known. Acting on
%% a partially converged membership can make this node believe it is the leader.
planner_leader() ->
    case ekka_membership:is_converged() of
        true -> ekka_membership:leader();
        false -> undefined
    end.

accepted_event(Node, EventRef) ->
    lists:member({Node, EventRef}, accepted_events()).

accepted_events() ->
    case erlang:get(?ACCEPTED_REPORTS_KEY) of
        undefined -> [];
        Events -> Events
    end.

mark_event(Node, EventRef) ->
    erlang:put(?ACCEPTED_REPORTS_KEY,
               lists:keystore(Node, 1, accepted_events(), {Node, EventRef})).

cancel_planner(Autoheal) ->
    erase(?PLANNER_LOG_KEY),
    _ = ensure_cancel_timer(Autoheal#autoheal.timer),
    case erlang:erase(?RECHECK_REPORTS_KEY) of
        undefined -> ok;
        {Reports, _} ->
            ?LOG(warning, "Membership recheck after peer recovery was cancelled for partition reports "
                 "from ~p. Verify cross-node MQTT delivery in both directions.", [Reports])
    end,
    Autoheal#autoheal{timer = undefined}.

start_worker(Kind, Targets, Fun) ->
    clear_dispatch_wait(),
    Id = erlang:unique_integer([positive]),
    Context = {Id, Kind, Targets, now_ms()},
    put(?WORKER_LOG, Context),
    spawn_link(fun() ->
        put(?RUN_ID, Id),
        ?LOG(warning, "event=autoheal_worker phase=start node=~p run_id=~p kind=~p targets=~0p",
             [node(), Id, Kind, Targets]),
        Result = Fun(),
        worker_result(Result),
        log_worker_finish(Context, Result)
    end).

%% The monitor receives a normal exit even when this worker reports a failure.
worker_result({error, Reason}) ->
    ekka_node_monitor ! {autoheal, {worker_failed, self(), Reason}};
worker_result(_) ->
    ok.

unresolved() ->
    case get(?UNRESOLVED) of undefined -> []; Nodes -> Nodes end.

log_worker_finish({Id, Kind, Targets, Start}, Result) ->
    Unresolved = unresolved(),
    {Level, Outcome, Reason, Text} = case Result of
        {crashed, Why} -> {critical, crashed, reason(Why), " Autoheal process crashed"};
        {error, {_Peer, Why}} when Kind =:= handoff -> {warning, failed, reason(Why), ""};
        {error, Why} -> {warning, failed, reason(Why), ""};
        Done when Unresolved =/= [], (Done =:= ok orelse Done =:= no_targets) ->
            {warning, partial, unresolved_targets, ""};
        ok -> {warning, done, none, ""};
        no_targets -> {warning, no_targets, no_remaining_targets, ""};
        handed_off -> {warning, handed_off, none, ""}
    end,
    Extra = case Unresolved of
        [] -> "";
        _ -> io_lib:format(" unresolved=~0p", [Unresolved])
    end,
    ?LOG(Level, "event=autoheal_worker phase=finish node=~p run_id=~p kind=~p targets=~0p "
         "result=~p elapsed_ms=~p reason=~p~s~s",
         [node(), Id, Kind, Targets, Outcome, now_ms() - Start, Reason, Extra, Text]).

now_ms() -> erlang:monotonic_time(millisecond).

reason({'EXIT', Why}) -> reason(Why);
reason({badrpc, Why}) -> reason(Why);
reason({error, Why}) -> reason(Why);
reason(Reason) when is_atom(Reason) -> Reason;
reason(Reason) when is_tuple(Reason), tuple_size(Reason) > 0 -> reason(element(1, Reason));
reason([{_Target, Reason} | _]) -> reason(Reason);
reason(_) -> unknown.

take_worker_failed() ->
    case erlang:erase(?WORKER_FAILED_KEY) of
        undefined -> false;
        Failed -> Failed
    end.

retain_report(Node) ->
    ?LOG(info, "Retained partition report from ~s", [Node]),
    retain_reports([Node]).

retain_reports(Reports) ->
    erlang:put(?PENDING_KEY, lists:usort(Reports ++ pending_reports())).

pending_reports() ->
    case erlang:get(?PENDING_KEY) of
        undefined -> [];
        Pending -> Pending
    end.

take_pending() ->
    case erlang:erase(?PENDING_KEY) of
        undefined -> [];
        Pending -> Pending
    end.

heal_node(Node) ->
    Key = {?MODULE, attempt, Node},
    Attempt = case get(Key) of undefined -> 1; Previous -> Previous + 1 end,
    put(Key, Attempt),
    Id = get(?RUN_ID),
    ?LOG(warning, "event=autoheal_rpc phase=start node=~p run_id=~p target=~p attempt=~p",
         [node(), Id, Node, Attempt]),
    Start = now_ms(),
    Reply = rpc:call(Node, ekka_cluster, heal, [shutdown_and_reboot], 30000),
    {Result, Reason, Text, Return} = rpc_result(Reply),
    Detail = case Result of
        membership_confirmed -> [];
        _ -> io_lib:format(": ~0p", [failure_tags(Reply, 5)], [{chars_limit, 256}])
    end,
    ?LOG(warning, "event=autoheal_rpc phase=finish node=~p run_id=~p target=~p attempt=~p "
         "result=~p elapsed_ms=~p reason=~p " ++ Text ++ "~ts",
         [node(), Id, Node, Attempt, Result, now_ms() - Start, Reason, Node, Detail]),
    Return.

%% Keep nested error tags, never callback data or stack arguments.
failure_tags(_, 0) -> '...';
failure_tags({Tag, Why}, Depth) when is_atom(Tag) -> {Tag, failure_tags(Why, Depth - 1)};
failure_tags(Why, _) -> reason(Why).

rpc_result(ok) ->
    {membership_confirmed, none, "Membership recovery completed on ~s", ok};
%% Older brokers acknowledge the membership restart on their first listener retry.
rpc_result({error, {application_restart_failed, {listener_start_retrying, _}}}) ->
    {membership_confirmed, listener_start_retrying,
     "Membership recovered on ~s; listener startup is retrying locally", ok};
rpc_result({error, {guard_refused, Reason}} = Reply) ->
    {refused, reason(Reason), "Heal ~s was refused", Reply};
rpc_result({error, Reason} = Reply) ->
    {failed, reason(Reason), "Heal ~s failed", Reply};
rpc_result({badrpc, Reason} = Reply) ->
    {unconfirmed, reason(Reason), "Heal ~s did not confirm completion", Reply};
rpc_result(Other) ->
    {unconfirmed, unexpected_reply, "Heal ~s returned an unexpected result", Other}.

ensure_cancel_timer(undefined) ->
    ok;
ensure_cancel_timer(TRef) ->
    catch erlang:cancel_timer(TRef).
