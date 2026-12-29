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

-module(ekka_node_monitor).

-behaviour(gen_server).

-include("ekka.hrl").

%% API
-export([start_link/0, stop/0]).

-export([partitions/0, autoheal_status/0, extend_autoclean/2]).

%% Internal Exports
-export([cast/2, run_after/2]).

%% RPC entry points
-export([ before_join/1
        , confirm_before_merge/3
        , report_partition/2
        , dispatch_heal/3
        , continue_heal/4
        ]).

%% gen_server Callbacks
-export([ init/1
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , terminate/2
        , code_change/3
        ]).

-record(state, {
          partitions :: list(node()),
          heartbeat  :: undefined | reference(),
          autoheal   :: undefined | ekka_autoheal:autoheal(),
          autoclean  :: ekka_autoclean:autoclean()
         }).

-define(SERVER, ?MODULE).
-define(CONFIRM_DELAY, 3000).
-define(CONFIRM_RETRY_KEY, {?MODULE, confirm_retry}).
-define(EPISODE_KEY, {?MODULE, partition_episode}).
-define(RETRY_LOG_KEY, {?MODULE, retry_log}).
-define(REPORTED_GEN_KEY, {?MODULE, reported_generation}).
-define(LAST_REPORT_KEY, {?MODULE, last_report}).
-define(REPORT_INFLIGHT_KEY, {?MODULE, report_inflight}).
-define(RETRY_LOG_INTERVAL, 60000).
-define(REPORT_TIMEOUT, 5000).
-define(REPORT_CALL_TIMEOUT, 4000).
-define(VALIDATION(Node), {?MODULE, validating, Node}).
-define(VALIDATION_LOG(Node), {?MODULE, validation_log, Node}).
-define(VALIDATION_TIMEOUT, 2000).
-define(HEAL_CALL_TIMEOUT, 9000).
-define(LOG(Level, Format, Args),
        logger:Level("Ekka(Monitor): " ++ Format, Args)).

%% @doc Start the node monitor.
-spec(start_link() -> {ok, pid()} | {error, term()}).
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

stop() -> gen_server:stop(?SERVER).

%% @doc Get partitions.
partitions() ->
    gen_server:call(?SERVER, partitions).

-spec autoheal_status() -> {off | on | healing, idle | running | {scheduled, non_neg_integer()}}.
autoheal_status() ->
    gen_server:call(?SERVER, autoheal_status, 250).

-spec extend_autoclean(pos_integer(), pos_integer()) -> ok.
extend_autoclean(From, To) when is_integer(From), From > 0, is_integer(To), To > From ->
    gen_server:call(?SERVER, {extend_autoclean, From, To}).

%% @private
cast(Node, Msg) ->
    gen_server:cast({?SERVER, Node}, Msg).

%% @private
run_after(Delay, Msg) ->
    erlang:send_after(Delay, ?SERVER, Msg).

%% @private
before_join(Joiner) ->
    {Running, Stopped} = join_view(),
    Connected = nodes(),
    Peers = [N || N <- Stopped, N =/= Joiner, lists:member(N, Connected)],
    case Peers of
        [] -> ok;
        _ ->
            Members = ordsets:union(Running, Stopped),
            _ = rpc:multicall(Peers, ?MODULE, confirm_before_merge,
                              [Joiner, Running, Members], 1000),
            ok
    end.

%% @private
%% A rejoining node may already be in one schema. Only compare the other members.
confirm_before_merge(Joiner, TargetRunning, TargetMembers) ->
    {Running, Stopped} = join_view(),
    Members = ordsets:union(Running, Stopped),
    Peers = ordsets:intersection(TargetRunning, Stopped),
    case Peers =/= [] andalso
         lists:delete(Joiner, Members) =/= lists:delete(Joiner, TargetMembers) of
        true ->
            erlang:send({?SERVER, node()}, {confirm_partition, Peers}, [noconnect]),
            lists:foreach(fun(N) ->
                erlang:send({?SERVER, N}, {confirm_partition, [node()]}, [noconnect])
            end, Peers);
        false ->
            ok
    end.

%% A stopped Mnesia may probe every schema member for running_db_nodes.
join_view() ->
    case mnesia:system_info(is_running) of
        yes -> ekka_mnesia:cluster_view();
        _ -> {[], []}
    end.

%% @private
%% A report is accepted only when this monitor is the leader at processing time.
%% The reply lets the reporter keep re-confirming until the partition clears.
report_partition(Reporter, EventRef) ->
    gen_server:call(?SERVER, {report_partition, Reporter, EventRef}, ?REPORT_CALL_TIMEOUT).

%% @private
%% The coordinator checks enabled/idle and registers its worker before replying.
dispatch_heal(Minority, SplitView, Ref) ->
    gen_server:call(?SERVER, {dispatch_heal, Minority, SplitView, Ref}, ?HEAL_CALL_TIMEOUT).

%% @private
%% Acknowledge a handoff only after the request is registered for this node.
continue_heal(Targets, Excluded, Delay, Attempts) ->
    gen_server:call(?SERVER, {continue_heal, Targets, Excluded, Delay, Attempts},
                    ?HEAL_CALL_TIMEOUT).

%%--------------------------------------------------------------------
%% gen_server Callbacks
%%--------------------------------------------------------------------

init([]) ->
    process_flag(trap_exit, true),
    rand:seed(exsplus, erlang:timestamp()),
    net_kernel:monitor_nodes(true, [{node_type, visible}, nodedown_reason]),
    {ok, _} = mnesia:subscribe(system),
    lists:foreach(fun(N) -> self() ! {nodeup, N, []} end, nodes() -- [node()]),
    State = #state{partitions = [],
                   autoheal   = ekka_autoheal:init(),
                   autoclean  = ekka_autoclean:init()
                  },
    {ok, ensure_heartbeat(State)}.

handle_call({extend_autoclean, From, To}, _From, State = #state{autoclean = Autoclean}) ->
    {reply, ok, State#state{autoclean = ekka_autoclean:extend(From, To, Autoclean)}};

handle_call(autoheal_status, _From, State0) ->
    #state{partitions = Ps, autoheal = Heal} = State = prune_partitions(State0),
    {reply, ekka_autoheal:status(Ps, Heal), State};
handle_call(partitions, _From, State0) ->
    #state{partitions = Partitions} = State = prune_partitions(State0),
    {reply, Partitions, State};

handle_call({report_partition, Reporter, EventRef}, _From,
            State = #state{autoheal = Autoheal}) ->
    case accept_report({report_partition, Reporter, EventRef}, Autoheal) of
        {ok, Autoheal1} ->
            {reply, {ok, generation()}, State#state{autoheal = Autoheal1}};
        {error, Reason} ->
            {reply, {error, Reason}, State}
    end;

handle_call({dispatch_heal, Minority, SplitView, Ref}, _From,
            State = #state{autoheal = Autoheal}) ->
    case autoheal_supports(start_heal_cluster, 3) of
        true ->
            case ekka_autoheal:start_heal_cluster(Minority, SplitView, ensure_autoheal(Autoheal)) of
                {ok, Autoheal1} ->
                    {reply, {ok, Ref}, State#state{autoheal = Autoheal1}};
                {error, Reason} ->
                    {reply, {error, Reason}, State}
            end;
        false ->
            {reply, {error, unavailable}, State}
    end;

handle_call({continue_heal, Targets, Excluded, Delay, Attempts}, _From,
            State = #state{autoheal = Autoheal}) ->
    case autoheal_supports(start_continue_heal, 5) of
        true ->
            case ekka_autoheal:start_continue_heal(Targets, Excluded, Delay, Attempts, ensure_autoheal(Autoheal)) of
                {ok, Autoheal1} ->
                    {reply, ok, State#state{autoheal = Autoheal1}};
                {error, Reason} ->
                    {reply, {error, Reason}, State}
            end;
        false ->
            {reply, {error, unavailable}, State}
    end;

handle_call({retained_reports, Reports, Receipt}, _From, State = #state{autoheal = Autoheal}) ->
    case accept_report({retained_reports, Reports, Receipt}, Autoheal) of
        {ok, Autoheal1} ->
            {reply, {ok, self()}, State#state{autoheal = Autoheal1}};
        {error, Reason} ->
            {reply, {error, Reason}, State}
    end;

handle_call(Req, _From, State) ->
    ?LOG(error, "Unexpected call: ~p", [Req]),
    {reply, ignore, State}.

handle_cast({heartbeat, _FromNode}, State) ->
    {noreply, State};

handle_cast({heartbeat, FromNode, Summary}, State) ->
    _ = ekka_member_admission:check_peer(FromNode, Summary),
    {noreply, State};
handle_cast({member_expired, Peer, Grant, Summary}, State) ->
    _ = ekka_member_admission:check_notice(Peer, Grant, Summary),
    {noreply, State};

handle_cast({suspect, FromNode, TargetNode}, State) ->
    ?LOG(info, "Suspect from ~s: ~s~n", [FromNode, TargetNode]),
    spawn(fun() ->
            Status = case net_adm:ping(TargetNode) of
                         pong -> up;
                         pang -> down
                     end,
            cast(FromNode, {confirm, TargetNode, Status})
          end),
    {noreply, State};

handle_cast({confirm, TargetNode, Status}, State) ->
    ?LOG(info, "Confirm ~s ~s", [TargetNode, Status]),
    {noreply, State};

handle_cast(Msg = {report_partition, _Node}, State) ->
    {noreply, autoheal_handle_msg(Msg, State)};
handle_cast(Msg = {heal_partition, _SplitView}, State) ->
    {noreply, autoheal_handle_msg(Msg, State)};
handle_cast(Msg = {heal_cluster, _, _}, State) ->
    {noreply, autoheal_handle_msg(Msg, State)};

handle_cast(Msg, State) ->
    ?LOG(error, "Unexpected cast: ~p", [Msg]),
    {noreply, State}.

handle_info({nodeup, Node, _Info}, State) ->
    ekka_membership:node_up(Node),
    check_returning_member(Node),
    {noreply, State};

handle_info({nodedown, Node, _Info}, State) ->
    clear_validation(Node),
    ekka_membership:node_down(Node),
    run_after(3000, {suspect, Node}),
    {noreply, State};

handle_info({suspect, Node}, State) ->
    case ekka_mnesia:running_nodes() -- [node(), Node] of
        [ProxyNode|_] ->
            cast(ProxyNode, {suspect, node(), Node});
        [] -> ignore
    end,
    {noreply, State};

handle_info({mnesia_system_event, {mnesia_up, Node}},
            State = #state{partitions = Partitions}) ->
    ekka_membership:mnesia_up(Node),
    case lists:member(Node, Partitions) of
        false -> ok;
        true -> ekka_membership:partition_healed(Node)
    end,
    {noreply, remaining_partitions(lists:delete(Node, Partitions), State)};

handle_info({mnesia_system_event, {mnesia_down, Node}}, State) ->
    ekka_membership:mnesia_down(Node),
    {noreply, State};

handle_info({mnesia_system_event, {inconsistent_database, Context, Node}}, State) ->
    ?LOG(critical, "Network partition detected from node ~s: ~p", [Node, Context]),
    case ekka_member_state:protocol() of
        legacy -> partition(Node, State);
        _ ->
            validate_partition(Node),
            {noreply, State}
    end;

handle_info({partition_identity, Node, Ref, Reply}, State) ->
    case get(?VALIDATION(Node)) of
        Ref -> validated(Node, Ref, Reply, State);
        _ -> {noreply, State}
    end;
handle_info({retry_validation, Node, Ref}, State) ->
    case get(?VALIDATION(Node)) of
        Ref -> validate_partition(Node);
        _ -> ok
    end,
    {noreply, State};

handle_info({mnesia_system_event, {mnesia_overload, Details}}, State) ->
    ?LOG(warning, "Mnesia overload: ~p", [Details]),
    {noreply, State};

handle_info({mnesia_system_event, Event}, State) ->
    ?LOG(error, "Mnesia system event: ~p", [Event]),
    {noreply, State};

%% A regular confirmation may have already reported while this timeout was queued.
handle_info({timeout, Ref, confirm_partition}, State) when is_reference(Ref) ->
    case get(?CONFIRM_RETRY_KEY) of
        Ref -> handle_info(confirm_partition, State);
        _ -> {noreply, State}
    end;

%% A join must not accelerate confirmation of an unrelated partition.
handle_info({confirm_partition, Peers}, State0) ->
    #state{partitions = Partitions} = State = prune_partitions(State0),
    case ordsets:is_disjoint(Peers, Partitions) of
        true -> {noreply, State};
        false -> {noreply, confirm_partition(Partitions, State)}
    end;

%% Confirm if we should report the partitions
handle_info(confirm_partition, State0) ->
    #state{partitions = Partitions} = State = prune_partitions(State0),
    case Partitions of
        [] -> cancel_retry(), {noreply, State};
        _ -> {noreply, confirm_partition(Partitions, State)}
    end;

handle_info({autoheal, Msg}, State) ->
    {noreply, autoheal_handle_msg(Msg, State)};

handle_info(heartbeat, State0) ->
    State = prune_partitions(State0),
    Members = ekka_mnesia:cluster_nodes(all),
    lists:foreach(fun heartbeat/1, Members -- [node()]),
    lists:foreach(fun check_returning_member/1, nodes() -- Members),
    %% A monitor reloaded over an existing partition may have lost its retry timer.
    maybe_resume_retry(State#state.partitions),
    {noreply, ensure_heartbeat(State#state{heartbeat = undefined})};

handle_info(Msg = {'EXIT', Pid, _Reason}, State = #state{autoheal = Autoheal}) ->
    case ekka_autoheal:proc(Autoheal) of
        Pid -> {noreply, autoheal_handle_msg(Msg, State)};
        _   -> {noreply, State}
    end;

%% Autoclean Event.
handle_info(autoclean, State = #state{autoclean = AutoClean}) ->
    {noreply, State#state{autoclean = ekka_autoclean:check(AutoClean)}};

handle_info({report_result, Ref, Leader, EventRef, Partitions, Result},
            State = #state{partitions = Current}) ->
    case get(?REPORT_INFLIGHT_KEY) of
        {Ref, _} -> _ = erase(?REPORT_INFLIGHT_KEY);
        _ -> ok
    end,
    case Current =/= [] andalso EventRef =:= report_ref(Current) of
        true -> handle_report_result(Leader, EventRef, Partitions, Result);
        false -> ok
    end,
    {noreply, State};

handle_info(Info, State) ->
    ?LOG(error, "Unexpected info: ~p", [Info]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

%% A removed peer may reconnect without a Mnesia partition event. Never dial it.
check_returning_member(Node) ->
    case ekka_member_admission:identity(Node) of
        {_, _, {removed, _}} = Summary -> connected_heartbeat(Node, Summary);
        {_, _, {active, G}} = Summary when G > 1 -> connected_heartbeat(Node, Summary);
        _ -> ok
    end.

connected_heartbeat(Node, Summary) ->
    Msg = {heartbeat, node(), Summary},
    erlang:send({?SERVER, Node}, {'$gen_cast', Msg}, [noconnect]).

heartbeat(Node) ->
    case ekka_member_admission:identity(Node) of
        legacy -> cast(Node, {heartbeat, node()});
        unknown -> ok;
        Summary -> cast(Node, {heartbeat, node(), Summary})
    end.

%% Only a disconnect supersedes the check. Mnesia may merge before it replies.
validate_partition(Node) ->
    case lists:member(Node, nodes()) of
        true -> request_identity(Node);
        false -> clear_validation(Node)
    end.

clear_validation(Node) ->
    erase(?VALIDATION_LOG(Node)),
    erase(?VALIDATION(Node)).

request_identity(Node) ->
    Ref = make_ref(),
    put(?VALIDATION(Node), Ref),
    Monitor = self(),
    spawn(fun() ->
        Reply = try erpc:call(Node, ekka_member_admission, identity, [node()], ?VALIDATION_TIMEOUT)
                catch
                    error:{exception, undef, [{ekka_member_admission, identity, [Self], _} | _]}
                        when Self =:= node() -> legacy;
                    _:_ -> unknown
                end,
        Monitor ! {partition_identity, Node, Ref, Reply}
    end).

validated(Node, Ref, Reply, State) ->
    case ekka_member_admission:check_peer(Node, Reply) of
        valid ->
            clear_validation(Node),
            partition(Node, State);
        unknown ->
            log_retry(?VALIDATION_LOG(Node), member_identity_unknown, [Node]),
            erlang:send_after(?CONFIRM_DELAY, self(), {retry_validation, Node, Ref}),
            {noreply, State};
        Result ->
            clear_validation(Node),
            ?LOG(warning, "Not reporting partition with ~p: ~p member identity", [Node, Result]),
            {noreply, State}
    end.

partition(Node, State = #state{partitions = Partitions}) ->
    ekka_membership:partition_occurred(Node),
    NewPartitions = lists:usort([Node | Partitions]),
    maybe_resume_retry(NewPartitions),
    %% A fresh Mnesia event can arrive while the same peer is still listed.
    put(?EPISODE_KEY, make_ref()),
    {noreply, State#state{partitions = NewPartitions}}.

%% A peer removed while offline never sends mnesia_up. Keep disconnected schema members.
prune_partitions(#state{partitions = []} = State) -> State;
prune_partitions(#state{partitions = Peers} = State) ->
    try
        yes = mnesia:system_info(is_running),
        Nodes = ekka_mnesia:schema_nodes(),
        true = lists:member(node(), Nodes),
        [P || P <- Peers, lists:member(P, Nodes)]
    of
        Peers -> State;
        Remaining -> remaining_partitions(Remaining, State)
    catch _:_ -> State end.

remaining_partitions([], State) ->
    erase(?LAST_REPORT_KEY),
    cancel_retry(),
    State#state{partitions = []};
remaining_partitions(Peers, State) ->
    maybe_resume_retry(Peers),
    State#state{partitions = Peers}.

%% TODO: This function triggers a bug in dialyzer, where it forgets about some record fields.
-dialyzer({nowarn_function, [ensure_heartbeat/1]}).
ensure_heartbeat(State = #state{heartbeat = undefined}) ->
    Interval = rand:uniform(2000) + 2000,
    State#state{heartbeat = run_after(Interval, heartbeat)};

ensure_heartbeat(State) ->
    State.

autoheal_handle_msg(Msg, State = #state{autoheal = Autoheal}) ->
    State#state{autoheal = ekka_autoheal:handle_msg(Msg, Autoheal)}.

%% A report is accepted only while this node is the leader. The reporter keeps
%% re-confirming until its local partition view clears, so a leader restart
%% between acceptance and planning is covered by the next confirmation.
accept_report(Msg, Autoheal) ->
    case ekka_autoheal:enabled() of
        false -> {error, disabled};
        {true, _} ->
            case ekka_membership:is_converged() andalso ekka_membership:leader() =:= node() of
                true -> {ok, ekka_autoheal:handle_msg(Msg, ensure_autoheal(Autoheal))};
                false -> {error, not_leader}
            end
    end.

%% Autoheal can be enabled after the monitor was started; initialize it lazily
%% instead of dropping the first reports.
ensure_autoheal(undefined) -> ekka_autoheal:init();
ensure_autoheal(Autoheal) -> Autoheal.

%% The two modules are loaded in sequence during a hot upgrade.
autoheal_supports(Function, Arity) ->
    erlang:function_exported(ekka_autoheal, Function, Arity).

generation() ->
    case ekka_membership:local_member() of
        #member{guid = Guid} -> {self(), Guid};
        false -> {self(), undefined}
    end.

%% Keep re-confirming while a partition is observed. If the leader was
%% restarted after accepting the report, the next confirmation reaches the
%% current leader instead of being released prematurely.
confirm_partition(Partitions, State) ->
    case ekka_autoheal:enabled() of
        false ->
            ?LOG(warning, "Autoheal is disabled, not reporting the partitions: ~p",
                 [Partitions]),
            cancel_retry(),
            State;
        {true, _} ->
            case ekka_membership:is_converged() of
                false ->
                    schedule_retry(Partitions, cluster_not_converged),
                    State;
                true ->
                    case ekka_membership:leader() of
                        Self when Self =:= node() ->
                            confirm_local_report(Partitions, State);
                        Leader ->
                            %% The acknowledged report also checks that the receiver
                            %% is still leader. Its result drives the next retry.
                            start_report(Leader, Partitions),
                            State
                    end
            end
    end.

%% A self-report must not call this monitor synchronously.
confirm_local_report(Partitions, State = #state{autoheal = Autoheal}) ->
    EventRef = report_ref(Partitions),
    case accept_report({report_partition, node(), EventRef}, Autoheal) of
        {ok, Autoheal1} ->
            log_delivered(node(), generation(), Partitions),
            ensure_retry(),
            State#state{autoheal = Autoheal1};
        {error, Reason} ->
            schedule_retry(Partitions, Reason),
            State
    end.

%% The report RPC runs in a helper process: a monitor must not wait for another
%% monitor's callback.
start_report(Leader, Partitions) ->
    Now = erlang:monotonic_time(millisecond),
    InFlight = case get(?REPORT_INFLIGHT_KEY) of
                   {_Ref, Started} when Now - Started > 10000 -> undefined;
                   Other -> Other
               end,
    case InFlight of
        undefined ->
            EventRef = report_ref(Partitions),
            Ref = make_ref(),
            put(?REPORT_INFLIGHT_KEY, {Ref, Now}),
            Self = self(),
            _ = spawn(fun() ->
                Result = rpc:call(Leader, ?MODULE, report_partition,
                                  [node(), EventRef], ?REPORT_TIMEOUT),
                Self ! {report_result, Ref, Leader, EventRef, Partitions, Result}
            end);
        _ ->
            ok
    end,
    ensure_retry(),
    ok.

handle_report_result(Leader, EventRef, Partitions, Result) ->
    case Result of
        {ok, Generation} ->
            log_delivered(Leader, Generation, Partitions),
            ensure_retry();
        {error, not_leader} ->
            schedule_retry(Partitions, {not_leader, Leader});
        {error, disabled} ->
            schedule_retry(Partitions, {autoheal_disabled, Leader});
        {badrpc, {'EXIT', {undef, [{?MODULE, report_partition, _, _} | _]}}} ->
            Generation = case ekka_membership:lookup_member(Leader) of
                             #member{guid = G} -> G;
                             false -> undefined
                         end,
            LegacyReport = {Leader, Generation, EventRef},
            case get(?LAST_REPORT_KEY) of
                LegacyReport -> ok;
                _ ->
                    put(?LAST_REPORT_KEY, LegacyReport),
                    cast(Leader, {report_partition, node()}),
                    ?LOG(warning, "event=autoheal_report node=~p leader=~p partitions=~0p "
                         "result=sent reason=legacy", [node(), Leader, Partitions])
            end,
            ensure_retry();
        {badrpc, Reason} ->
            schedule_retry(Partitions, {report_failed, Leader, Reason});
        Other ->
            schedule_retry(Partitions, {report_rejected, Leader, Other})
    end.

log_delivered(Leader, Generation, Partitions) ->
    Report = {Leader, Generation, episode(), Partitions},
    case {put(?REPORTED_GEN_KEY, Report), erase(?RETRY_LOG_KEY)} of
        {Report, undefined} -> ok;
        _ ->
            ?LOG(warning, "event=autoheal_report node=~p leader=~p partitions=~0p "
                 "result=accepted Leader ~s accepted the partition report: ~0p",
                 [node(), Leader, Partitions, Leader, Partitions])
    end.

report_ref(Partitions) ->
    Guid = case ekka_membership:local_member() of
               #member{guid = G} -> G;
               false -> undefined
           end,
    {Guid, episode(), lists:usort(Partitions)}.

episode() ->
    case get(?EPISODE_KEY) of
        undefined -> 0;
        Episode -> Episode
    end.

schedule_retry(Partitions, Reason) ->
    log_retry(?RETRY_LOG_KEY, Reason, Partitions),
    ensure_retry().

log_retry(LogKey, Reason, Partitions) ->
    Now = erlang:monotonic_time(millisecond),
    {Cause, Leader, Detail} = case Reason of
        {Tag, Target, Error} -> {Tag, Target, retry_error(Error)};
        {Tag, Target} -> {Tag, Target, none};
        Tag -> {Tag, undefined, none}
    end,
    Seen = case get(LogKey) of
        {Leader, Partitions, Times} -> Times;
        _ -> #{}
    end,
    Key = {Cause, Detail},
    case maps:get(Key, Seen, undefined) of
        Last when is_integer(Last), Now - Last < ?RETRY_LOG_INTERVAL ->
            ok;
        Previous ->
            put(LogKey, {Leader, Partitions, Seen#{Key => Now}}),
            {Level, Text} = case Previous of
                undefined -> {critical, "Cannot report the partitions"};
                _ -> {warning, "Still cannot report the partitions"}
            end,
            ?LOG(Level, "event=autoheal_report node=~p leader=~p partitions=~0p "
                 "result=waiting reason=~p retry_interval_ms=~p ~s ~0p (~0P); retrying",
                 [node(), Leader, Partitions, Cause, ?CONFIRM_DELAY, Text, Partitions, Reason, 7])
    end.

%% Keep a finite set of retry keys without retaining RPC replies or stack arguments.
retry_error({'EXIT', Error}) -> retry_error(Error);
retry_error({error, Error}) -> retry_error(Error);
retry_error({Tag, _}) -> retry_error(Tag);
retry_error(Tag) when Tag =:= timeout; Tag =:= noproc; Tag =:= nodedown; Tag =:= undef -> Tag;
retry_error(_) -> other.

%% Retries are tracked in the process dictionary so that #state{} keeps its shape:
%% Ekka is hot-upgraded by load_module only, without code_change.
ensure_retry() ->
    case get(?CONFIRM_RETRY_KEY) of
        undefined ->
            start_retry(),
            started;
        Ref ->
            case erlang:read_timer(Ref) of
                false -> start_retry(), started;
                _ -> ok
            end
    end.

start_retry() ->
    Ref = erlang:start_timer(?CONFIRM_DELAY, self(), confirm_partition),
    put(?CONFIRM_RETRY_KEY, Ref).

maybe_resume_retry([]) -> ok;
maybe_resume_retry(_Partitions) ->
    case {get(?CONFIRM_RETRY_KEY), ekka_autoheal:enabled()} of
        {undefined, {true, _}} -> ensure_retry();
        _ -> ok
    end.

cancel_retry() ->
    case get(?CONFIRM_RETRY_KEY) of
        undefined ->
            ok;
        Ref ->
            _ = erlang:cancel_timer(Ref),
            _ = erase(?CONFIRM_RETRY_KEY),
            ok
    end,
    _ = erase(?RETRY_LOG_KEY),
    _ = erase(?REPORTED_GEN_KEY),
    ok.
