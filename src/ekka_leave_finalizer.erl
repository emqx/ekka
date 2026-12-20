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
    case ekka_member_state:member(Initiator) of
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
    case ekka_member_state:attempt_result(node(), Attempt, Cookie) of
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

wait(Worker, Monitor, {_, Cookie, Attempt} = Recovery, Prepared) ->
    receive
        {{finish, {N, Cookie, Attempt, Outcome}}, Worker, Ref}
          when N =:= node(), (Outcome =:= removed orelse Outcome =:= aborted) ->
            Result = complete(Cookie, Attempt, Outcome, Prepared),
            Worker ! {Ref, Result};
        {{finish, _}, From, Ref} ->
            From ! {Ref, {error, mismatched_removal}},
            wait(Worker, Monitor, Recovery, Prepared);
        {'DOWN', Monitor, process, Worker, _} when Prepared ->
            recover(Recovery);
        {'DOWN', Monitor, process, Worker, _} -> ok
    end.

recover({Contacts, Cookie, Attempt} = Recovery) ->
    Replies = erpc:multicall(Contacts, ekka_member_state, attempt_result,
                             [node(), Attempt, Cookie], 5000),
    case lists:usort([R || {ok, R} <- Replies, R =:= removed orelse R =:= aborted]) of
        [Result] ->
            complete(Cookie, Attempt, Result, true);
        _ ->
            Missing = [N || {N, {Class, _}} <- lists:zip(Contacts, Replies), Class =/= ok],
            warn_pending(Cookie, Attempt, [R || {ok, R} <- Replies], Missing),
            timer:sleep(5000),
            recover(Recovery)
    end.

complete(Cookie, Attempt, Result, Prepared) ->
    logger:notice("Removal receipt: cluster=~p target=~p coordinator=~p attempt=~p result=~p prepared=~p",
                  [Cookie, node(), node(Attempt), Attempt, Result, Prepared]),
    finalize(Result, Prepared).

warn_pending(Cookie, Attempt, Replies, Missing) ->
    Now = erlang:monotonic_time(second),
    case get(last_warning) of
        Last when is_integer(Last), Now - Last < 60 -> ok;
        _ ->
            put(last_warning, Now),
            logger:warning("Removal unresolved, services stopped and data retained. "
                           "Waiting for receipt: cluster=~p target=~p coordinator=~p attempt=~p "
                           "replies=~p unavailable=~p", [Cookie, node(), node(Attempt), Attempt, Replies, Missing])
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
