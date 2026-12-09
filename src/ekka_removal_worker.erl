-module(ekka_removal_worker).

-export([remove/2, start_link/4, init/4, reconcile/1, admission/1, outcome/1, check_offline/1]).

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
    case ekka_member_removal:phase(Node) of
        Phase when Phase =:= pending; Phase =:= pending_after_removal -> reconcile_locked(Node);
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
            case ekka_member_removal:member(Node) of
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
    case register_pending(Node, Check, make_ref()) of
        ok -> delete_if_current(Node, Check, offline, Previous);
        Error -> Error
    end.

start_attempt(Node, Check, Previous, Worker) ->
    Attempt = make_ref(),
    case register_pending(Node, Check, Attempt) of
        ok ->
            case Check() of
                true -> prepare(Node, Check, Previous, Worker, Attempt);
                false -> abort(Node, offline, Previous, ignore)
            end;
        Error -> Error
    end.

register_pending(Node, Check, Mode) ->
    case ekka_member_removal:register_pending(Node, Mode) of
        {error, no_retained_disc_copy} ->
            case ekka_member_removal:ensure_retained_copy(Node) of
                ok ->
                    case Check() of
                        true -> ekka_member_removal:register_pending(Node, Mode);
                        false -> ignore
                    end;
                Error -> Error
            end;
        Result -> Result
    end.

prepare(Node, Check, Previous, Worker, Attempt) ->
    Contacts = ekka_mnesia:cluster_nodes(all) -- [Node],
    Cookie = mnesia:table_info(schema, cookie),
    case rpc:call(Node, ekka_leave_finalizer, start, [{Worker, self(), Cookie, Attempt}, Contacts], 5000) of
        {ok, Pid} ->
            case ekka_leave_finalizer:prepare(Pid) of
                ok -> delete_if_current(Node, Check, Pid, Previous);
                {error, foreign_schema} -> delete_if_current(Node, Check, Pid, Previous);
                Error -> abort(Node, Pid, Previous, Error)
            end;
        {badrpc, nodedown} -> delete_if_current(Node, Check, offline, Previous);
        Error -> abort(Node, offline, Previous, {error, {prepare_failed, Error}})
    end.

delete_if_current(Node, Check, Target, Previous) ->
    case Check() of
        false -> abort(Node, Target, Previous, ignore);
        true ->
            case delete_schema_copy(Node) of
                ok ->
                    Result = finish_removal(Node, schema_committed, removed, 3),
                    {finalize, Target, removed, Result};
                {error, Reason} -> abort(Node, Target, Previous, {error, Reason})
            end
    end.

delete_schema_copy(Node) ->
    case ekka_mnesia:del_schema_copy(Node) of
        ok -> mnesia_lib:del(extra_db_nodes, Node), ok;
        Error -> Error
    end.

finish_removal(Node, Outcome, Expected, Retries) ->
    case ekka_member_removal:finish(Node, Outcome) of
        ok -> ok;
        Error ->
            case ekka_member_removal:phase(Node) of
                Expected -> ok;
                Phase when Retries > 0,
                    (Phase =:= pending orelse Phase =:= pending_after_removal orelse Phase =:= unavailable) ->
                    timer:sleep(1000),
                    finish_removal(Node, Outcome, Expected, Retries - 1);
                _ -> finish_error(Outcome, Error)
            end
    end.

finish_error(schema_committed, Error) -> {error, {removal_committed_decision_pending, Error}};
finish_error({aborted, _}, Error) -> Error.

abort(Node, Target, Previous, Result) ->
    case finish_removal(Node, {aborted, Previous}, Previous, 3) of
        ok -> {finalize, Target, aborted, Result};
        Error -> {error, {pending_removal, Result, Error}}
    end.

complete_online({finalize, offline, _, Result}) -> Result;
complete_online({finalize, Pid, Outcome, Result}) ->
    case ekka_leave_finalizer:finish(Pid, Outcome) of
        ok -> Result;
        Failure -> {error, {Outcome, Result, Failure}}
    end;
complete_online(Result) -> Result.

reconcile(Node) ->
    ekka_member_removal:with_lock(Node, fun() -> reconcile_locked(Node) end).

reconcile_locked(Node) ->
    case outcome(Node) of
        {Phase, false} when Phase =:= pending; Phase =:= pending_after_removal ->
            ekka_member_removal:finish(Node, removed);
        {Phase, true} when Phase =:= pending; Phase =:= pending_after_removal ->
            {error, {previous_removal_unconfirmed, Details}} = Error = uncertain(Node, Phase),
            gen_server:cast(ekka_member_removal, {uncertain, Node, Details}),
            Error;
        {unavailable, _} -> {error, removal_table_unavailable};
        {_, unavailable} -> {error, cluster_view_unavailable};
        _ -> ok
    end.

outcome(Node) ->
    {ekka_member_removal:phase(Node), ekka_member_removal:member(Node)}.

admission(Node) ->
    case ekka_member_removal:protocol() of
        legacy -> ok;
        enabled ->
            case ekka_member_removal:phase(Node) of
                Phase when Phase =:= pending; Phase =:= pending_after_removal -> uncertain(Node, Phase);
                unavailable -> {error, removal_table_unavailable};
                _ -> ok
            end;
        unavailable -> {error, cluster_view_unavailable}
    end.

uncertain(Node, Phase) ->
    Details = #{target => Node, observer => node(), initiator => ekka_member_removal:pending_initiator(Node),
                last_confirmed => Phase, reason => missing_schema_result,
                schema_member => ekka_member_removal:member(Node), target_stopped => unknown},
    {error, {previous_removal_unconfirmed, Details}}.
