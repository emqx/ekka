-module(ekka_removal_worker).

-export([remove/2, start_link/4, init/4, reconcile/1, admission/1, outcome/1, check_offline/1]).

-record(attempt, {node, cookie, ref, previous, target = offline}).

remove(Node, Check) ->
    case whereis(ekka_removal_workers) of
        undefined -> {error, removal_worker_not_started};
        Supervisor -> start_removal(Supervisor, Node, Check)
    end.

start_removal(Supervisor, Node, Check) ->
    Ref = make_ref(),
    Caller = {self(), Ref},
    Once = atomics:new(1, []),
    case supervisor:start_child(Supervisor, [Node, Check, Caller, Once]) of
        {ok, Pid} ->
            Monitor = monitor(process, Pid),
            receive
                {Ref, Result} -> demonitor(Monitor, [flush]), Result;
                {'DOWN', Monitor, process, Pid, Why} -> {error, {removal_interrupted, Why}}
            end;
        Error -> Error
    end.

start_link(Node, Check, Caller, Once) ->
    Fresh = atomics:compare_exchange(Once, 1, 0, 1) =:= ok,
    proc_lib:start_link(?MODULE, init, [Node, Check, Caller, Fresh]).

init(Node, Check, {Caller, Ref}, Fresh) ->
    proc_lib:init_ack({ok, self()}),
    %% A supervisor restart may only reconcile the original decision.
    case Fresh of
        true ->
            Worker = self(),
            Result = ekka_mnesia:guarded(Node, [], fun() -> begin_removal(Node, Check, Worker) end),
            Caller ! {Ref, complete_online(Result)};
        false -> reconcile(Node)
    end.

begin_removal(Node, Check, Worker) ->
    case ekka_member_state:repair_locked(Node) of
        ok -> remove_current(Node, Check, Worker);
        Error -> Error
    end.

remove_current(Node, Check, Worker) ->
    case ekka_member_state:phase(Node) of
        Phase when Phase =:= pending; Phase =:= pending_after_removal -> reconcile_current(Node);
        unavailable -> {error, removal_table_unavailable};
        Previous ->
            case Check() of
                false -> ignore;
                true -> remove_member(Node, Check, Previous, Worker)
            end
    end.

remove_member(Node, Check, Previous, Worker) ->
    case lists:member(Node, ekka_mnesia:running_nodes()) of
        true -> start_attempt(Node, Check, Previous, Worker);
        false ->
            case ekka_member_state:member(Node) of
                true -> probe_offline_member(Node, Check, Previous);
                false -> {error, node_not_in_cluster};
                unavailable -> {error, cluster_view_unavailable}
            end
    end.

probe_offline_member(Node, Check, Previous) ->
    Cookie = mnesia:table_info(schema, cookie),
    case rpc:call(Node, ?MODULE, check_offline, [Cookie], 5000) of
        ok -> remove_offline(Node, Check, Previous);
        {badrpc, nodedown} -> remove_offline(Node, Check, Previous);
        {badrpc, Reason} -> {error, {badrpc, Reason}};
        Error -> Error
    end.

check_offline(Cookie) ->
    case mnesia:system_info(is_running) of
        no -> ok;
        yes ->
            case mnesia:table_info(schema, cookie) of
                Cookie -> {error, partitioned_member};
                _ -> ok
            end;
        _ -> {error, cluster_view_unavailable}
    end.

remove_offline(Node, Check, removed) ->
    case register_pending(Node, Check, keep_removed) of
        ok ->
            case Check() of
                true -> delete_schema_copy(Node);
                false -> ignore
            end;
        Error -> Error
    end;
remove_offline(Node, Check, Previous) ->
    start_attempt(Node, Check, Previous, offline).

start_attempt(Node, Check, Previous, Worker) ->
    Ref = make_ref(),
    Attempt = #attempt{node = Node, cookie = mnesia:table_info(schema, cookie),
                       ref = Ref, previous = Previous},
    case register_pending(Node, Check, Ref) of
        ok when Worker =:= offline -> delete_if_current(Attempt, Check);
        ok ->
            case Check() of
                true -> prepare(Attempt, Check, Worker);
                false -> abort(Attempt, ignore)
            end;
        Error -> Error
    end.

register_pending(Node, Check, Mode) ->
    case ekka_member_state:register_pending(Node, Mode) of
        {error, no_retained_disc_copy} ->
            case ekka_member_state:ensure_retained_copy(Node) of
                ok ->
                    case Check() of
                        true -> ekka_member_state:register_pending(Node, Mode);
                        false -> ignore
                    end;
                Error -> Error
            end;
        Result -> Result
    end.

prepare(#attempt{node = Node, cookie = Cookie, ref = Ref} = Attempt, Check, Worker) ->
    Contacts = ekka_mnesia:cluster_nodes(all) -- [Node],
    try erpc:call(Node, ekka_leave_finalizer, start, [{Worker, self(), Cookie, Ref}, Contacts], 5000) of
        {ok, Pid} ->
            Online = Attempt#attempt{target = Pid},
            case ekka_leave_finalizer:prepare(Pid) of
                ok -> delete_if_current(Online, Check);
                {error, foreign_schema} -> delete_if_current(Online, Check);
                Error -> abort(Online, Error)
            end;
        Error -> abort(Attempt, {error, {prepare_failed, Error}})
    catch
        error:{erpc, noconnection} -> delete_if_current(Attempt, Check);
        Class:Reason -> abort(Attempt, {error, {prepare_failed, {Class, Reason}}})
    end.

delete_if_current(#attempt{node = Node} = Attempt, Check) ->
    case Check() of
        false -> abort(Attempt, ignore);
        true ->
            case delete_schema_copy(Node) of
                ok -> finish_removal(Attempt, schema_committed, removed, ok);
                Error -> abort(Attempt, Error)
            end
    end.

delete_schema_copy(Node) ->
    case ekka_mnesia:del_schema_copy(Node) of
        ok -> mnesia_lib:del(extra_db_nodes, Node), ok;
        Error -> Error
    end.

abort(#attempt{previous = Previous} = Attempt, Result) ->
    finish_removal(Attempt, {aborted, Previous}, aborted, Result).

finish_removal(#attempt{node = N, cookie = Id, ref = Ref, target = Target} = A, Outcome, Expected, Result) ->
    case confirm(A, Outcome, Expected, 3) of
        {ok, Decision} ->
            Reply = case Expected of
                removed -> save_removal(N, Id, Ref, Decision);
                aborted -> Result
            end,
            {finalize, Target, {N, Id, Ref, Expected}, Reply};
        Error ->
            %% The worker exits after replying. A prepared target then queries its own receipt.
            logger:error("Removal unresolved: cluster=~p target=~p coordinator=~p attempt=~p "
                         "schema_result=~p receipt=unknown reason=~p", [Id, N, node(), Ref, Outcome, Error]),
            case Expected of
                removed -> {error, {removal_committed_decision_pending, Error}};
                aborted -> {error, {pending_removal, Result, Error}}
            end
    end.

confirm(#attempt{node = Node, cookie = Cookie, ref = Ref} = A, Outcome, Expected, Retries) ->
    Result = ekka_member_state:finish(Node, Ref, Outcome),
    case ekka_member_state:receipt(Node, Ref, Cookie) of
        {Expected, Decision} -> {ok, Decision};
        {pending, _} when Retries > 0 ->
            timer:sleep(1000),
            confirm(A, Outcome, Expected, Retries - 1);
        _ when Result =:= ok -> {error, receipt_unavailable};
        _ -> Result
    end.

save_removal(Node, Cookie, Ref, Decision) ->
    case ekka_member_snapshot:observe(Cookie, #{Node => Decision}) of
        ok ->
            logger:notice("Removal committed: cluster=~p target=~p coordinator=~p attempt=~p "
                          "decision=~p coordinator_snapshot=ok", [Cookie, Node, node(), Ref, Decision]),
            ok;
        {error, Why} ->
            Details = #{cluster => Cookie, target => Node, coordinator => node(), attempt => Ref,
                        decision => Decision, reason => Why},
            logger:error("Removal committed but coordinator snapshot failed: ~p", [Details]),
            {error, {removal_committed_snapshot_failed, Details}}
    end.

complete_online({finalize, offline, _, Result}) -> Result;
complete_online({finalize, Pid, {_, _, _, Outcome} = Receipt, Result}) ->
    case ekka_leave_finalizer:finish(Pid, Receipt) of
        ok -> Result;
        Failure -> {error, {Outcome, Result, Failure}}
    end;
complete_online(Result) -> Result.

reconcile(Node) ->
    ekka_member_state:with_lock(Node, fun() -> reconcile_locked(Node) end).

reconcile_locked(Node) ->
    case ekka_member_state:repair_locked(Node) of
        ok -> reconcile_current(Node);
        Error -> Error
    end.

reconcile_current(Node) ->
    case outcome(Node) of
        {removed, true} ->
            case lists:member(Node, ekka_mnesia:running_nodes()) of
                true -> ok;
                false -> remove_offline(Node, fun() ->
                    ekka_member_state:phase(Node) =:= removed andalso
                        not lists:member(Node, ekka_mnesia:running_nodes())
                end, removed)
            end;
        {Phase, false} when Phase =:= pending; Phase =:= pending_after_removal ->
            case ekka_member_state:pending(Node) of
                {ok, Ref} ->
                    Cookie = mnesia:table_info(schema, cookie),
                    A = #attempt{node = Node, cookie = Cookie, ref = Ref},
                    case confirm(A, removed, removed, 0) of
                        {ok, Decision} -> save_removal(Node, Cookie, Ref, Decision);
                        Error -> Error
                    end;
                unknown -> {error, removal_state_changed}
            end;
        {Phase, true} when Phase =:= pending; Phase =:= pending_after_removal ->
            {error, {previous_removal_unconfirmed, Details}} = Error = uncertain(Node, Phase),
            gen_server:cast(ekka_member_state, {uncertain, Node, Details}),
            Error;
        {unavailable, _} -> {error, removal_table_unavailable};
        {_, unavailable} -> {error, cluster_view_unavailable};
        _ -> ok
    end.

outcome(Node) ->
    {ekka_member_state:phase(Node), ekka_member_state:member(Node)}.

admission(Node) ->
    case ekka_member_state:protocol() of
        legacy -> ok;
        enabled ->
            case ekka_member_state:phase(Node) of
                Phase when Phase =:= pending; Phase =:= pending_after_removal -> uncertain(Node, Phase);
                unavailable -> {error, removal_table_unavailable};
                _ -> ok
            end;
        unavailable -> {error, cluster_view_unavailable}
    end.

uncertain(Node, Phase) ->
    Details = #{target => Node, observer => node(), initiator => ekka_member_state:pending_initiator(Node),
                last_confirmed => Phase, reason => missing_schema_result,
                schema_member => ekka_member_state:member(Node), target_stopped => unknown},
    {error, {previous_removal_unconfirmed, Details}}.
