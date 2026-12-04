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
        , handle_msg/2
        , continue_heal/4
        , planning_view/0
        , dispatch_tickets/1
        , deliver_report/3
        , copy_deferred_table/0
        , accept_retained_reports/1
        ]).

-boot_mnesia({copy_deferred_table, []}).
-copy_mnesia({copy_deferred_table, []}).

-ifdef(TEST).
%% Exported for test-suite access only. Not part of the public API.
-export([heal_node/1]).
-endif.

-record(autoheal, {delay, role, proc, timer}).

-define(DEFERRED_KEY, {?MODULE, deferred}).
-define(DEFERRED_TABLE, ekka_autoheal_deferred).
-define(PENDING_KEY, {?MODULE, pending}).
-define(RECHECK_REPORTS_KEY, {?MODULE, recheck_reports}).
-define(WORKER_FAILED_KEY, {?MODULE, worker_failed}).
-define(WORKER_KEY, {?MODULE, worker}).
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

init() ->
    case enabled() of
        {true, Delay} ->
            Waits = restore_deferred(),
            [check_reporter_later(Ref, 0) || Ref <- maps:keys(Waits)],
            #autoheal{delay = Delay};
        false -> undefined
    end.

enabled() ->
    case ekka:env(cluster_autoheal, true) of
        false -> false;
        true  -> {true, ?DEFAULT_DELAY};
        Delay when is_integer(Delay) ->
            {true, Delay}
    end.

proc(undefined) -> undefined;
proc(#autoheal{proc = Proc}) -> Proc.

handle_msg(Msg, undefined) ->
    ?LOG(error, "Autoheal not enabled! Unexpected msg: ~p", [Msg]), undefined;

handle_msg({report_partition, Node}, Autoheal = #autoheal{proc = Proc})
    when Proc =/= undefined ->
    retain_report(Node),
    Autoheal;

handle_msg({report_partition, Node}, Autoheal = #autoheal{delay = Delay}) ->
    case ekka_membership:leader() =:= node() of
        true ->
            schedule_planner(Delay, Autoheal#autoheal{role = leader});
        false ->
            ?LOG(critical, "I am not leader, but received partition report from ~s", [Node]),
            Autoheal
    end;

handle_msg({retained_reports, Reports}, Autoheal = #autoheal{proc = undefined, delay = Delay}) ->
    retain_reports(Reports),
    case ekka_membership:leader() =:= node() of
        true ->
            schedule_planner(0, Autoheal);
        false ->
            %% Two nodes can disagree about leadership while their views converge.
            schedule_planner(max(1000, Delay), Autoheal)
    end;
handle_msg({retained_reports, Reports}, Autoheal) ->
    retain_reports(Reports),
    Autoheal;

handle_msg({create_splitview, Node}, Autoheal = #autoheal{timer = undefined})
  when Node =:= node() ->
    Autoheal;
handle_msg({create_splitview, Node}, Autoheal = #autoheal{delay = Delay, proc = Proc})
  when Node =:= node(), Proc =/= undefined ->
    ?LOG(info, "Deferring a heal planner run until the heal in progress finishes", []),
    schedule_planner(Delay, Autoheal);
handle_msg({create_splitview, Node}, Autoheal = #autoheal{delay = Delay})
  when Node =:= node() ->
    case ekka_membership:is_all_alive() of
        true ->
            case read_split_view() of
                {ok, SplitView} ->
                    Recheck = erlang:erase(?RECHECK_REPORTS_KEY),
                    plan_after_recheck(SplitView, take_pending(), Delay, cancel_planner(Autoheal), Recheck);
                {error, Reason} ->
                    log_planner_wait({view_unavailable, Reason}),
                    schedule_planner(Delay, Autoheal)
            end;
        false ->
            log_planner_wait(members_unreachable),
            schedule_planner(Delay, Autoheal)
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
            Proc = spawn_link(fun() -> worker_result(fun() -> heal_partition(SplitView, Delay) end) end),
            Autoheal#autoheal{role = coordinator, proc = Proc}
    end;

handle_msg({heal_cluster, Minority, SplitView},
           Autoheal = #autoheal{proc = undefined, delay = Delay}) ->
    remember_worker(normal),
    Proc = spawn_link(fun() -> worker_result(fun() -> heal_cluster(Minority, SplitView, Delay) end) end),
    Autoheal#autoheal{role = coordinator, proc = Proc};

handle_msg({heal_cluster, _Minority, _SplitView}, Autoheal = #autoheal{proc = _Proc}) ->
    ?LOG(info, "Ignoring a heal request while another heal is in progress", []),
    Autoheal;

handle_msg({continue_heal, Nodes, Excluded, Delay, Attempts},
           Autoheal = #autoheal{proc = undefined}) ->
    remember_worker(normal),
    Proc = spawn_link(fun() -> worker_result(fun() -> heal_nodes(Nodes, Excluded, Delay, Attempts) end) end),
    Autoheal#autoheal{role = coordinator, proc = Proc};

handle_msg({continue_heal, _, _, _, _}, Autoheal) ->
    ?LOG(info, "Ignoring a heal request while another heal is in progress", []),
    Autoheal;

handle_msg({heal_partition, SplitView}, Autoheal = #autoheal{proc = _Proc}) ->
    ?LOG(info, "Ignoring a heal request while another heal is in progress: ~p", [SplitView]),
    Autoheal;

handle_msg(save_deferred, Autoheal) ->
    case persistent_term:get(?DEFERRED_KEY, #{}) of
        {unsaved, Waits} -> save_or_retry(Waits, Autoheal#autoheal.delay);
        _ -> ok
    end,
    Autoheal;
handle_msg({check_reporter, Ref}, Autoheal) ->
    case maps:find(Ref, deferred()) of
        {ok, {dispatch, Ticket, Targets}} ->
            start_dispatch(Ref, Ticket, Targets, Autoheal);
        {ok, {Node, Details, _}} ->
            Owner = self(),
            spawn_link(fun() ->
                Ready = enabled() =/= false andalso (catch reporter_ready(Node, Details)) =:= true,
                Owner ! {autoheal, {reporter_checked, Ref, Ready}}
            end),
            Autoheal;
        error -> Autoheal
    end;
handle_msg({reporter_checked, Ref, Ready}, Autoheal) ->
    case maps:take(Ref, deferred()) of
        {{dispatch, _, _}, _} -> Autoheal;
        {{_, _, Reports}, Other} when Ready, Autoheal#autoheal.proc =:= undefined,
                                            Autoheal#autoheal.timer =:= undefined ->
            Next = {dispatch, make_ref(), lists:usort(Reports)},
            checkpoint(Ref, Other#{Ref => Next}, Autoheal);
        {_, _} ->
            check_reporter_later(Ref, max(1000, Autoheal#autoheal.delay)),
            Autoheal;
        error -> Autoheal
    end;
handle_msg({dispatch_result, Ref, Ticket, Result}, Autoheal) ->
    case maps:take(Ref, deferred()) of
        {{dispatch, Ticket, [Target | Rest]}, Other} ->
            finish_dispatch(Result, Target, Rest, Ref, Other, Autoheal);
        _ -> Autoheal
    end;

handle_msg({worker_failed, Pid, Reason}, Autoheal = #autoheal{proc = Pid}) ->
    erlang:put(?WORKER_FAILED_KEY, {error, Reason}),
    Autoheal;
handle_msg({worker_failed, _Pid, _Reason}, Autoheal) ->
    Autoheal;
handle_msg({'EXIT', Pid, normal}, Autoheal = #autoheal{proc = Pid}) ->
    Autoheal1 = Autoheal#autoheal{proc = undefined},
    Kind = take_worker(),
    case {Kind, take_worker_failed()} of
        {_, {error, {await_reporter, Node, Details, Reports}}} ->
            await_reporter(Node, Details, Reports, Autoheal1);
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
handle_msg({'EXIT', Pid, Reason}, Autoheal = #autoheal{proc = Pid}) ->
    ?LOG(critical, "Autoheal process crashed: ~p", [Reason]),
    _ = take_worker_failed(),
    case take_worker() of
        {dispatch, Ref, _} -> check_reporter_later(Ref, max(1000, Autoheal#autoheal.delay));
        _ -> ok
    end,
    warn_pending_reports({worker_exit, Reason}),
    _Retry = ekka_node_monitor:run_after(1000, confirm_partition),
    cancel_planner(Autoheal#autoheal{proc = undefined});

handle_msg(Msg, Autoheal) ->
    ?LOG(critical, "Unexpected msg: ~p", [Msg, Autoheal]),
    Autoheal.

find_split_view(Nodes, Views) ->
    ClusterView = lists:zipwith(
        fun(N, {Running, Stopped}) -> {N, Running, Stopped} end,
        Nodes,
        Views
    ),
    MajorityView = lists:sort(fun compare_node_views/2, ClusterView),
    find_split_view(MajorityView).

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

find_heal_plan([{_Node, R0, P0} | Rest]) ->
    %% If we have more than one parition in split view, we need to reboot _all_ of the nodes
    %% in each view's partition (i.e. ⋃(Partitions)) for better safety. But then we need to
    %% find candidates to do it, as ⋃(Running) ∖ ⋃(Partitions).
    {_Nodes, Rs, Ps} = lists:unzip3(Rest),
    URunning = ordsets:union(lists:map(fun ordsets:from_list/1, [R0 | Rs])),
    UPartitions = ordsets:union(lists:map(fun ordsets:from_list/1, [P0 | Ps])),
    {ordsets:subtract(URunning, UPartitions), UPartitions};
find_heal_plan([]) ->
    {}.

plan_after_view(View, [], Delay, Autoheal) ->
    plan_heal(View, [], Delay, Autoheal);
plan_after_view(View, Reports, Delay, Autoheal) ->
    case ekka_membership:leader() of
        Leader when Leader =:= node() ->
            plan_heal(View, Reports, Delay, Autoheal);
        Leader ->
            forward_reports(Leader, Reports),
            Autoheal
    end.

%% A complete membership view hides the route divergence that the retained reports are
%% about, so those reporters are restarted serially. The normal planner still wins when
%% the view shows a split: the reports were only needed to get here.
plan_heal({SplitView, Blocked}, PendingReports, Delay, Autoheal) ->
    case find_heal_plan(SplitView) of
        {Candidates = [_ | _], Minority} ->
            %% Non-empty list of candidates, choose a coordinator.
            CoordNode = pick_coordinator(Candidates),
            ekka_node_monitor:cast(CoordNode, {heal_cluster, Minority -- Blocked, SplitView}),
            Autoheal;
        {[], Cluster} ->
            %% It's very unlikely but possible to have empty list of candidates.
            ekka_node_monitor:cast(node(), {heal_cluster, Cluster -- Blocked, SplitView}),
            Autoheal;
        {} ->
            heal_reported_nodes(PendingReports -- Blocked, Delay, Autoheal)
    end.

resume_after_heal(Autoheal) ->
    case pending_reports() of
        [] ->
            Autoheal;
        Pending ->
            case ekka_membership:leader() of
                Leader when Leader =:= node() ->
                    ?LOG(info, "Heal worker exited; planning again for retained report(s): ~p",
                         [Pending]),
                    schedule_planner(0, Autoheal);
                Leader ->
                    forward_reports(Leader, take_pending()),
                    cancel_planner(Autoheal)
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
            case ekka_membership:leader() of
                Leader when Leader =/= A, Other =/= [] -> forward_reports(Leader, Other);
                _ -> retain_reports(Other)
            end,
            erlang:put(?RECHECK_REPORTS_KEY, {Repeated, undefined}),
            schedule_planner(0, Autoheal)
    end.

plan_after_recheck(View, Pending, Delay, Autoheal, undefined) ->
    plan_after_view(View, Pending, Delay, Autoheal);
plan_after_recheck({[], _} = View, Pending, Delay, Autoheal, {Reports, _}) ->
    ?LOG(warning, "Membership view is complete after peer recovery; partition reports from ~p "
         "only triggered a recheck. Verify cross-node MQTT delivery in both directions.", [Reports]),
    plan_after_view(View, Pending, Delay, Autoheal);
plan_after_recheck({SplitView, _} = View, Pending, Delay, Autoheal, {Reports, _}) ->
    case ekka_membership:leader() of
        Leader when Leader =:= node() ->
            ?LOG(warning, "Autoheal on ~p is planning a heal after peer recovery. "
                 "Partition reports from ~0p, split view: ~0p", [Leader, Reports, SplitView]),
            plan_heal(View, Pending, Delay, Autoheal);
        Leader ->
            ?LOG(warning, "Autoheal on ~p stopped planning after peer recovery because ~p is leader. "
                 "Partition reports from ~0p, split view: ~0p", [node(), Leader, Reports, SplitView]),
            case Pending of
                [] -> ok;
                _ -> forward_reports(Leader, Pending)
            end,
            Autoheal
    end.

log_planner_wait(Reason) ->
    case erlang:get(?RECHECK_REPORTS_KEY) of
        {_, Reason} ->
            ok;
        {Reports, _} ->
            ?LOG(warning, "Membership recheck after peer recovery is waiting for a usable view. "
                 "Partition reports from ~0p, reason: ~0p", [Reports, Reason]),
            erlang:put(?RECHECK_REPORTS_KEY, {Reports, Reason});
        undefined ->
            case Reason of
                {view_unavailable, Error} ->
                    ?LOG(warning, "Could not read the cluster view for autoheal: ~p", [Error]);
                members_unreachable -> ok
            end
    end.

forward_reports(Leader, Reports) ->
    ?LOG(info, "Forwarding retained partition reports ~p to the leader ~s", [Reports, Leader]),
    case rpc:call(Leader, ?MODULE, accept_retained_reports, [Reports], 5000) of
        ok ->
            ok;
        {badrpc, {'EXIT', {undef, [{?MODULE, accept_retained_reports, _, _} | _]}}} ->
            lists:foreach(fun(Node) ->
                ekka_node_monitor:cast(Leader, {report_partition, Node})
            end, Reports);
        Error ->
            ?LOG(warning, "Could not confirm delivery of retained reports to ~s: ~p", [Leader, Error])
    end.

accept_retained_reports(Reports) when is_list(Reports) ->
    ekka_node_monitor ! {autoheal, {retained_reports, Reports}},
    ok.

heal_reported_nodes([], _Delay, Autoheal) ->
    Autoheal;
heal_reported_nodes(Reports, Delay, Autoheal) ->
    Running = ekka_mnesia:running_nodes(),
    Targets = [Node || Node <- Reports, lists:member(Node, Running)],
    case Targets of
        [] ->
            ?LOG(info, "Retained reporters are no longer running; no heal is needed: ~p",
                 [Reports]),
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
            ?LOG(error, "No peer is available to take over this node's restart", []),
            Autoheal;
        _ ->
            ?LOG(info, "Healing retained reporters ~p before handing off this node's restart",
                 [Peers]),
            remember_worker(handoff),
            Proc = spawn_link(fun() ->
                worker_result(fun() -> heal_peers_then_handoff(Peers, Delay) end)
            end),
            Autoheal#autoheal{role = coordinator, proc = Proc}
    end;
start_reported_heal(Candidates, Reports, Delay, Autoheal) ->
    Coordinator = pick_coordinator(Candidates),
    case Coordinator =:= node() of
        true ->
            handle_msg({continue_heal, Reports, [?REPORTED_HEAL], Delay, ?HEAL_ATTEMPTS}, Autoheal);
        false ->
            ?LOG(info, "Delegating the reported-node heal to ~s: ~p", [Coordinator, Reports]),
            case request_handoff(Coordinator, Reports, [?REPORTED_HEAL], Delay, ?HEAL_ATTEMPTS) of
                unavailable ->
                    start_reported_heal(Candidates -- [Coordinator], Reports, Delay, Autoheal);
                _ ->
                    Autoheal
            end
    end.

heal_peers_then_handoff(Peers, Delay) ->
    case heal_peers(Peers, Delay) of
        ok ->
            handoff_coordinator(lists:reverse(Peers), Peers, Delay);
        {error, {await_reporter, _, _, _}} = Deferred ->
            Deferred;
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
        {error, {application_restart_failed, {listener_start_retrying, Details}}} ->
            {error, {await_reporter, Peer, Details, Rest ++ [node()]}};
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
    case request_handoff(Peer, [node()], [?REPORTED_HEAL | Peers], Delay, ?HEAL_ATTEMPTS) of
        ok ->
            ?LOG(info, "Handoff request for this node's restart was sent to ~s", [Peer]);
        unavailable ->
            handoff_coordinator(Rest, Peers, Delay);
        {error, _} = Error ->
            Error
    end.

request_handoff(Coordinator, Targets, Excluded, Delay, Attempts) ->
    case rpc:call(Coordinator, ?MODULE, continue_heal,
                  [Targets, Excluded, Delay, Attempts], 5000) of
        ok ->
            ok;
        {badrpc, {'EXIT', {undef, [{?MODULE, continue_heal, _, _} | _]}}} ->
            ?LOG(warning, "Node ~s does not support autoheal handoff", [Coordinator]),
            unavailable;
        Error ->
            ?LOG(critical, "Unconfirmed autoheal handoff of ~p to ~s: ~p. "
                           "Waiting for a new partition event.", [Targets, Coordinator, Error]),
            {error, Error}
    end.

pick_coordinator(Candidates) ->
    case lists:member(node(), Candidates) of
        true -> node();
        false -> ekka_membership:coordinator(Candidates)
    end.

heal_cluster(Minority, SplitView, Delay) ->
    ?tp(critical, "Healing cluster partition", #{
        need_reboot => Minority,
        split_view => SplitView
    }),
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
            Proc = spawn_link(fun() ->
                worker_result(fun() -> recover_peer(B, C, Nodes, Delay) end)
            end),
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
    case wait_for_peer_recovery(B, C, Nodes, Delay, undefined) of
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

wait_for_peer_recovery(B, C, Nodes, Delay, PreviousWait) ->
    Status = case enabled() of
                 false -> {error, autoheal_disabled};
                 {true, _} -> peer_recovery_status(B, C, Nodes)
             end,
    case Status of
        {wait, Reason} ->
            log_peer_wait(B, C, Reason, PreviousWait),
            timer:sleep(Delay),
            wait_for_peer_recovery(B, C, Nodes, Delay, Reason);
        {ok, _, _} = Ready ->
            case enabled() of
                false -> {error, autoheal_disabled};
                {true, _} -> Ready
            end;
        Result -> Result
    end.

log_peer_wait(_B, _C, Reason, Reason) ->
    ok;
log_peer_wait(B, C, Reason, _PreviousWait) ->
    ?LOG(warning, "Autoheal on ~p is waiting to heal ~p after ~p stopped. Reason: ~p.",
         [node(), B, C, Reason]).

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

check_recovery_view(Node, C, Nodes, {Running, Stopped} = View) ->
    case valid_view(Node, View) andalso lists:sort(Running ++ Stopped) =:= Nodes of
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

heal_nodes(Requested, Excluded, Delay, Attempts, RecoveryTarget) ->
    Nodes = Requested -- deferred_reporters(),
    Batch = case lists:member(?REPORTED_HEAL, Excluded) of
        true -> heal_reporters(Nodes, []);
        false -> [{Node, heal_membership(Node)} || Node <- Nodes]
    end,
    case Batch of
        {error, _} = Deferred -> Deferred;
        Results -> settle_heal_results(Results, Excluded, Delay, Attempts, RecoveryTarget)
    end.

%% Membership recovery is complete before the application retry starts. Keep
%% the retained reports and replan using the current Mnesia views.
heal_membership(Node) ->
    case heal_node(Node) of
        {error, {application_restart_failed, {listener_start_retrying, _}}} -> ok;
        Result -> Result
    end.

%% When cycling the reporters themselves, a broker that failed to return
%% cannot take traffic while the next reporter is restarted.
heal_reporters([], Done) ->
    lists:reverse(Done);
heal_reporters([Node | Rest], Done) ->
    case heal_node(Node) of
        {error, {application_restart_failed, {listener_start_retrying, Details}}} ->
            Refused = [Peer || {Peer, Result} <- Done, retryable(Result)],
            {error, {await_reporter, Node, Details, Refused ++ Rest}};
        {error, {application_restart_failed, _}} = Error when Rest =/= [] ->
            ?LOG(warning, "Broker on ~p did not restart; stopping the reported-node heal. "
                 "Remaining reporters: ~p", [Node, Rest]),
            lists:reverse([{Node, Error} | Done]);
        Result ->
            heal_reporters(Rest, [{Node, Result} | Done])
    end.

await_reporter(_Node, _Details, [], Autoheal) ->
    resume_after_heal(Autoheal);
await_reporter(Node, Details, Reports, Autoheal) ->
    Ref = make_ref(),
    Waits = (deferred())#{Ref => {Node, Details, Reports}},
    save_or_retry(Waits, Autoheal#autoheal.delay),
    %% Reports received during this worker may duplicate its unfinished targets.
    erlang:put(?PENDING_KEY, pending_reports() -- lists:usort(Reports)),
    ?LOG(warning, "Deferring reporters ~p while listener startup retries on ~p", [Reports, Node]),
    check_reporter_later(Ref, 0),
    resume_after_heal(Autoheal).

check_reporter_later(Ref, Delay) ->
    erlang:send_after(Delay, self(), {autoheal, {check_reporter, Ref}}).

%% The same ref is used for the whole serial plan, with one durable ticket per target.
checkpoint(Ref, Waits, Autoheal) ->
    case save_deferred(Waits) of
        ok when is_map_key(Ref, Waits) -> check_reporter_later(Ref, 0);
        ok -> ok;
        error -> check_reporter_later(Ref, max(1000, Autoheal#autoheal.delay))
    end,
    Autoheal.

start_dispatch(Ref, Ticket, Targets, Autoheal = #autoheal{proc = undefined, timer = undefined, delay = Delay}) ->
    Monitor = self(),
    remember_worker({dispatch, Ref, Ticket}),
    Pid = spawn_link(fun() ->
        Result = dispatch_report(Targets, Ticket, Delay),
        Monitor ! {autoheal, {dispatch_result, Ref, Ticket, Result}}
    end),
    Autoheal#autoheal{role = coordinator, proc = Pid};
start_dispatch(Ref, _, _, Autoheal) ->
    check_reporter_later(Ref, max(1000, Autoheal#autoheal.delay)),
    Autoheal.

dispatch_report([Target | Rest], Ticket, Delay) ->
    case ekka_membership:is_all_alive() andalso read_split_view() of
        {ok, {View, _}} ->
            %% A reachable minority member may be absent from our running_db_nodes.
            case {lists:member(Target, ekka_mnesia:cluster_nodes(all)), find_heal_plan(View)} of
                {false, _} -> {done, ok};
                {true, {_, Minority}} ->
                    case [N || N <- [Target | Rest], lists:member(N, Minority)] of
                        [Target | _] -> deliver_ticket(Target, Ticket, Delay);
                        [First | _] -> deliver_ticket(Target, Ticket, {yield_to, First});
                        [] -> replan
                    end;
                {true, {}} -> deliver_ticket(Target, Ticket, Delay)
            end;
        _ -> retry
    end.

deliver_ticket(Target, Ticket, Action) ->
    case rpc:call(Target, ?MODULE, deliver_report, [node(), Ticket, Action], 35000) of
        {done, _} = Done -> Done;
        {badrpc, {'EXIT', {undef, [{?MODULE, deliver_report, _, _} | _]}}} ->
            ?LOG(warning, "Deferred heal on ~p awaits ticket support on that node", [Target]),
            retry;
        {badrpc, Reason} ->
            ?LOG(warning, "Deferred heal on ~p has no confirmed reply: ~p; retrying the same ticket",
                 [Target, Reason]),
            retry;
        retry -> retry;
        aborted -> retry
    end.

finish_dispatch({done, {yield_to, First}}, Target, Rest, Ref, Other, Autoheal) ->
    %% The target confirmed it did not execute this ticket. Heal the visible minority first.
    Next = {dispatch, make_ref(), [First, Target | lists:delete(First, Rest)]},
    checkpoint(Ref, Other#{Ref => Next}, Autoheal);
finish_dispatch({done, ok}, _, [_ | _] = Rest, Ref, Other, Autoheal) ->
    checkpoint(Ref, Other#{Ref => {dispatch, make_ref(), Rest}}, Autoheal);
finish_dispatch({done, {error, {application_restart_failed, {listener_start_retrying, Details}}}},
                Target, [_ | _] = Rest, Ref, Other, Autoheal) ->
    checkpoint(Ref, Other#{Ref => {Target, Details, Rest}}, Autoheal);
finish_dispatch({done, Result}, Target, Rest, Ref, Other, Autoheal) ->
    case Result of
        ok -> ok;
        _ -> ?LOG(warning, "Deferred heal of ~p returned ~p; remaining reports: ~p", [Target, Result, Rest])
    end,
    checkpoint(Ref, Other, Autoheal);
finish_dispatch(Reason, _, _, Ref, _, Autoheal = #autoheal{delay = Delay}) ->
    check_reporter_later(Ref, max(1000, Delay)),
    case Reason =:= replan andalso ekka_membership:leader() of
        false -> Autoheal;
        Leader when Leader =:= node() -> schedule_planner(0, Autoheal);
        Leader ->
            %% Ask the current leader to process the visible split without adding a reporter.
            forward_reports(Leader, []),
            Autoheal
    end.

%% The recipient keeps one receipt per coordinator. Before replacing it, consult
%% the coordinator's committed plan so a delayed RPC cannot resurrect a retired ticket.
dispatch_tickets(Target) ->
    %% Delivery retries if the owner's copy is still loading.
    [Ticket || {dispatch, Ticket, [Head | _]} <- maps:values(read_saved_waits(0)), Head =:= Target].

deliver_report(Owner, Ticket, Action) ->
    Lock = {{?MODULE, receipt, Owner}, self()},
    global:trans(Lock, fun() -> receive_ticket(Owner, Ticket, Action) end, [node()], 0).

receive_ticket(Owner, Ticket, Action) ->
    ok = ensure_deferred_table(),
    Key = {receipt, Owner},
    Cache = {?MODULE, Key},
    case mnesia:dirty_read(?DEFERRED_TABLE, Key) of
        [{_, _, {Ticket, {done, _} = Done}}] -> Done;
        [{_, _, {Ticket, running}}] ->
            %% Acquiring the lock means the previous executor exited.
            %% If its VM also died, restarting this broker again would be unsafe.
            Result = case persistent_term:get(Cache, undefined) of
                {Ticket, Saved} -> Saved;
                _ -> {done, {error, unconfirmed_heal}}
            end,
            store_receipt(Key, {Ticket, Result}),
            persistent_term:erase(Cache),
            Result;
        Previous ->
            case can_accept_ticket(Owner, Ticket, Previous) of
                true ->
                    Result = execute_ticket(Key, Ticket, Action),
                    %% A failed final disk write can be retried without cycling a live broker.
                    persistent_term:put(Cache, {Ticket, Result}),
                    store_receipt(Key, {Ticket, Result}),
                    persistent_term:erase(Cache),
                    Result;
                false -> retry
            end
    end.

can_accept_ticket(Owner, Ticket, Previous) ->
    case rpc:call(Owner, ?MODULE, dispatch_tickets, [node()], 5000) of
        Active when is_list(Active) ->
            OldTickets = [Old || {_, _, {Old, _}} <- Previous],
            lists:member(Ticket, Active) andalso
                not lists:any(fun(Old) -> lists:member(Old, Active) end, OldTickets);
        _ -> false
    end.

execute_ticket(_, _, {yield_to, _} = Yield) -> {done, Yield};
execute_ticket(Key, Ticket, Delay) ->
    store_receipt(Key, {Ticket, running}),
    {done, heal_peer(node(), Delay, ?HEAL_ATTEMPTS)}.

store_receipt(Key, Receipt) ->
    {atomic, ok} = mnesia:sync_transaction(fun() ->
        mnesia:write({?DEFERRED_TABLE, Key, Receipt})
    end),
    ok = mnesia:sync_log().

deferred() ->
    case persistent_term:get(?DEFERRED_KEY, #{}) of
        {unsaved, Waits} -> Waits;
        Waits -> Waits
    end.

%% Only the local monitor writes this snapshot. Keeping it in a local_content
%% disc copy ties its lifetime to this node's schema, including explicit leave.
restore_deferred() ->
    case persistent_term:get(?DEFERRED_KEY, undefined) of
        {unsaved, Waits} ->
            %% Keep a failed write retryable across an application restart.
            self() ! {autoheal, save_deferred},
            Waits;
        _ ->
            Waits = read_saved_waits(infinity),
            persistent_term:put(?DEFERRED_KEY, Waits),
            Waits
    end.

read_saved_waits(Timeout) ->
    case lists:member(?DEFERRED_TABLE, mnesia:system_info(local_tables)) of
        true ->
            ok = mnesia:wait_for_tables([?DEFERRED_TABLE], Timeout),
            case mnesia:dirty_read(?DEFERRED_TABLE, node()) of
                [] -> #{};
                [{_, _, Waits}] -> Waits
            end;
        false -> #{}
    end.

save_or_retry(Waits, Delay) ->
    case save_deferred(Waits) of
        ok -> ok;
        error ->
            persistent_term:put(?DEFERRED_KEY, {unsaved, Waits}),
            erlang:send_after(max(1000, Delay), self(), {autoheal, save_deferred})
    end.

save_deferred(Waits) ->
    try
        ok = ensure_deferred_table(),
        {atomic, ok} = mnesia:sync_transaction(fun() ->
            case map_size(Waits) of
                0 -> mnesia:delete({?DEFERRED_TABLE, node()});
                _ -> mnesia:write({?DEFERRED_TABLE, node(), Waits})
            end
        end),
        ok = mnesia:sync_log(),
        persistent_term:put(?DEFERRED_KEY, Waits)
    catch Class:Reason ->
        ?LOG(error, "Could not persist deferred autoheal reports on ~p: ~p:~p; will retry",
             [node(), Class, Reason]),
        error
    end.

ensure_deferred_table() ->
    case lists:member(?DEFERRED_TABLE, mnesia:system_info(local_tables)) of
        true -> ok;
        false ->
            %% A schema change (including leave) can be coordinated by any member.
            %% Include offline members so creation waits for their copies. Older members
            %% cannot add a copy on startup and need one to take the schema write lock.
            ok = ekka_mnesia:create_table(?DEFERRED_TABLE,
                [{disc_copies, ekka_mnesia:cluster_nodes(all)}, {local_content, true},
                 {attributes, [owner, waits]}]),
            copy_deferred_table()
    end.

copy_deferred_table() ->
    case lists:member(?DEFERRED_TABLE, mnesia:system_info(tables)) andalso
         not lists:member(?DEFERRED_TABLE, mnesia:system_info(local_tables)) of
        true -> ekka_mnesia:copy_table(?DEFERRED_TABLE, disc_copies);
        false -> ok
    end.

deferred_reporters() ->
    lists:usort(lists:append([Reports || {_, _, Reports} <- maps:values(deferred())])).

%% Read each coordinator's deferred targets along with its membership view.
planning_view() ->
    {ekka_mnesia:cluster_view(), deferred_reporters()}.

reporter_ready(Node, #{application := App, worker := Worker})
  when is_atom(App), is_pid(Worker), node(Worker) =:= Node ->
    %% The broker may already be listening while later reboot callbacks are still running.
    rpc:call(Node, erlang, is_process_alive, [Worker], 5000) =:= false andalso
        ekka_node:is_running(Node, App, 5000);
reporter_ready(Node, _LegacyListenerError) ->
    %% Earlier EMQX callbacks supplied the error alone, without the retry worker.
    ekka_node:is_running(Node, emqx, 5000).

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
    case read_split_view() of
        {ok, {SplitView, Blocked}} ->
            case find_heal_plan(SplitView) of
                {Candidates, Minority} ->
                    dispatch_retry(Candidates, Minority, lists:usort(Blocked ++ Excluded),
                                   Delay, Attempts, RecoveryTarget);
                {} ->
                    case lists:member(?REPORTED_HEAL, Excluded) of
                        true ->
                            heal_nodes([Node || {Node, _} <- Failed] -- Blocked, Excluded, Delay, Attempts);
                        false ->
                            ok
                    end
            end;
        {error, Reason} ->
            ?LOG(warning, "Could not re-read the cluster view to retry autoheal: ~p", [Reason]),
            retry_heal(State, Delay, Attempts - 1)
    end.

dispatch_retry(Candidates, Minority, Excluded, Delay, Attempts, RecoveryTarget) ->
    Targets = Minority -- Excluded,
    case {Targets, lists:member(node(), Minority), Candidates} of
        {[], _, _} ->
            ok;
        {_, true, [_ | _]} ->
            Coordinator = pick_coordinator(Candidates),
            case request_handoff(Coordinator, Targets, Excluded, Delay, Attempts) of
                unavailable ->
                    heal_nodes(Targets -- [node()], Excluded, Delay, Attempts, RecoveryTarget);
                Result ->
                    Result
            end;
        _ ->
            heal_nodes(Targets -- [node()], Excluded, Delay, Attempts, RecoveryTarget)
    end.

continue_heal(Targets, Excluded, Delay, Attempts) ->
    ekka_node_monitor ! {autoheal, {continue_heal, Targets, Excluded, Delay, Attempts}},
    ok.

%% Only a refusal that happened before the membership change started and is known to be
%% transient can be retried. Any other error means the change may have started or its
%% outcome is unknown (a badrpc or a failure after the stop/start). Replaying it
%% could stop the peer again.
retryable({error, {guard_refused, Reason}}) -> ekka_mnesia:transient_refusal(Reason);
retryable(_) -> false.

read_split_view() ->
    Nodes = ekka_mnesia:cluster_nodes(all),
    case rpc:multicall(Nodes, ?MODULE, planning_view, [], 30000) of
        {Replies, []} when length(Replies) =:= length(Nodes) ->
            Samples = [planning_sample(N, R) || {N, R} <- lists:zip(Nodes, Replies)],
            case [N || {N, View, Held} <- Samples, not (valid_view(N, View) andalso is_node_list(Held))] of
                [] ->
                    Views = [View || {_, View, _} <- Samples],
                    Blocked = lists:usort(lists:append([Held || {_, _, Held} <- Samples])),
                    {ok, {find_split_view(Nodes, Views), Blocked}};
                Invalid -> {error, {invalid_cluster_views, Invalid}}
            end;
        {_, BadNodes} ->
            {error, {cluster_view_unavailable, BadNodes}}
    end.

planning_sample(Node, {badrpc, {'EXIT', {undef, [{?MODULE, planning_view, [], _} | _]}}}) ->
    {Node, rpc:call(Node, ekka_mnesia, cluster_view, [], 5000), []};
planning_sample(Node, {View, Held}) -> {Node, View, Held};
planning_sample(Node, Invalid) -> {Node, Invalid, []}.

valid_view(Node, {Running, Stopped}) ->
    is_node_list(Running) andalso is_node_list(Stopped) andalso
        lists:member(Node, Running) andalso
        ordsets:is_disjoint(ordsets:from_list(Running), ordsets:from_list(Stopped));
valid_view(_, _) ->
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

cancel_planner(Autoheal) ->
    _ = ensure_cancel_timer(Autoheal#autoheal.timer),
    case erlang:erase(?RECHECK_REPORTS_KEY) of
        undefined -> ok;
        {Reports, _} ->
            ?LOG(warning, "Membership recheck after peer recovery was cancelled for partition reports "
                 "from ~p. Verify cross-node MQTT delivery in both directions.", [Reports])
    end,
    Autoheal#autoheal{timer = undefined}.

worker_result(Fun) ->
    case Fun() of
        {error, Reason} -> ekka_node_monitor ! {autoheal, {worker_failed, self(), Reason}};
        _ -> ok
    end.

take_worker_failed() ->
    case erlang:erase(?WORKER_FAILED_KEY) of
        undefined -> false;
        Failed -> Failed
    end.

retain_report(Node) ->
    ?LOG(info, "Retained partition report from ~s", [Node]),
    retain_reports([Node]).

retain_reports(Reports) ->
    erlang:put(?PENDING_KEY, lists:usort(Reports ++ pending_reports()) -- deferred_reporters()).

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
    Result = rpc:call(Node, ekka_cluster, heal, [shutdown_and_reboot], 30000),
    case Result of
        ok ->
            ?LOG(info, "Healed ~s for autoheal", [Node]),
            ok;
        {error, {guard_refused, Reason}} ->
            ?LOG(warning, "Heal ~s was refused: ~p", [Node, Reason]),
            {error, {guard_refused, Reason}};
        {error, {application_restart_failed, {listener_start_retrying, _}}} = Pending ->
            ?LOG(warning, "Mnesia healed on ~s; listener startup is retrying locally", [Node]),
            Pending;
        {error, Reason} ->
            ?LOG(warning, "Heal ~s failed: ~p", [Node, Reason]),
            {error, Reason};
        {badrpc, Reason} ->
            ?LOG(warning, "Heal ~s did not confirm completion: ~p",
                 [Node, Reason]),
            {badrpc, Reason};
        Other ->
            ?LOG(warning, "Heal ~s returned ~p", [Node, Other]),
            Other
    end.

ensure_cancel_timer(undefined) ->
    ok;
ensure_cancel_timer(TRef) ->
    catch erlang:cancel_timer(TRef).
