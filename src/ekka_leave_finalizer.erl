-module(ekka_leave_finalizer).

-export([start/2, init/2, prepare/1, finish/2]).

start(Owner, Contacts) -> proc_lib:start(?MODULE, init, [Owner, Contacts]).

init({Worker, Guard, Cookie, Attempt}, Contacts) ->
    true = group_leader(whereis(init), self()),
    ok = with_operation(capture),
    Monitor = monitor(process, Worker),
    proc_lib:init_ack({ok, self()}),
    receive
        {prepare, Guard, Ref} ->
            Result = with_operation(fun() -> prepare_cluster(node(Worker), Cookie, Attempt) end),
            Stopped = case Result of
                ok -> ekka_mnesia:ensure_stopped();
                Error -> Error
            end,
            Guard ! {Ref, Stopped},
            wait(Worker, Monitor, {Contacts, Cookie, Attempt}, Result =:= ok);
        {'DOWN', Monitor, process, Worker, _} -> ok
    end.

prepare_cluster(Initiator, Cookie, Attempt) ->
    case ekka_member_removal:member(Initiator) of
        true ->
            case mnesia:table_info(schema, cookie) of
                Cookie -> prepare_member(Cookie, Attempt);
                _ -> {error, foreign_schema}
            end;
        false -> {error, foreign_schema};
        unavailable -> {error, cluster_view_unavailable}
    end.

prepare_member(Cookie, Attempt) ->
    %% Registration rejects new coordinations on this node while its intent is pending.
    case ekka_member_removal:attempt_result(node(), Attempt, Cookie) of
        pending ->
            case supervisor:which_children(ekka_removal_workers) of
                [] -> ekka_cluster:prepare(leave);
                _ -> {error, coordinating_removal}
            end;
        _ -> {error, cluster_view_changed}
    end.

prepare(Pid) -> request(Pid, prepare).
finish(Pid, Outcome) -> request(Pid, {finish, Outcome}).

request(Pid, Msg) ->
    Ref = monitor(process, Pid),
    Pid ! {Msg, self(), Ref},
    receive
        {Ref, Result} -> demonitor(Ref, [flush]), Result;
        {'DOWN', Ref, process, Pid, Why} -> {error, {finalizer_down, Why}}
    end.

wait(Worker, Monitor, Recovery, Prepared) ->
    receive
        {{finish, Outcome}, Worker, Ref} ->
            Result = finalize(Outcome, Prepared),
            Worker ! {Ref, Result};
        {'DOWN', Monitor, process, Worker, _} when Prepared ->
            recover(Recovery);
        {'DOWN', Monitor, process, Worker, _} -> ok
    end.

recover({Contacts, Cookie, Attempt} = Recovery) ->
    {Replies, _} = rpc:multicall(Contacts, ekka_member_removal, attempt_result,
                                 [node(), Attempt, Cookie], 5000),
    case lists:usort([R || R <- Replies, R =:= removed orelse R =:= aborted]) of
        [Result] -> finalize(Result, true);
        _ -> timer:sleep(5000), recover(Recovery)
    end.

finalize(_, false) -> ok;
finalize(aborted, true) -> with_operation(fun ekka_cluster:reboot/0);
finalize(removed, true) ->
    Result = ekka_mnesia:guarded(node(), [], fun() ->
        with_operation(fun() ->
            case mnesia:system_info(is_running) of
                no -> ekka_mnesia:delete_schema();
                _ -> {error, mnesia_still_running}
            end
        end)
    end),
    case Result of
        ok -> with_operation(fun ekka_cluster:reboot/0);
        {error, Reason} ->
            case ekka_mnesia:transient_refusal(Reason) of
                true -> timer:sleep(1000), finalize(removed, true);
                false -> Result
            end
    end.

with_operation(Fun) ->
    case ekka:callback(leave_operation) of
        {ok, Guard} -> Guard(Fun);
        undefined when Fun =:= capture -> ok;
        undefined -> Fun()
    end.
