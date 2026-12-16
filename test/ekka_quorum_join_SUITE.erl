-module(ekka_quorum_join_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include("ekka.hrl").

-copy_mnesia({pause_copy, []}).

suite() -> [{timetrap, {seconds, 60}}].
all() -> ekka_ct:all(?MODULE).

init_per_testcase(Case, Config) ->
    Names = case Case of
        t_concurrent_join -> [qa, qb, qc, qd];
        t_joiners_can_form_quorum -> [qa, qb, qc];
        _ -> [qa, qb]
    end,
    Nodes = [ekka_ct:start_slave(ekka, N) || N <- Names],
    [{nodes, Nodes} | Config].

end_per_testcase(_, Config) ->
    [catch ekka_ct:stop_slave(N) || N <- proplists:get_value(nodes, Config)],
    ok.

t_concurrent_join(Config) ->
    Nodes = [A, B, C, D] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, join, [A]),
    wait_ring([A, B]),
    First = start_copy(C, A),
    Second = start_copy(D, A),
    [wait_joining(N, J) || N <- [A, B], J <- [C, D]],
    wait_ring([A, B]),
    ?assertNot(erpc:call(A, ekka_membership, is_converged, [])),
    %% Hold a session across both joins and contend from another broker.
    Pending = rpc:async_call(A, ?MODULE, hold_session, [self()]),
    Owner = receive {held, Pid, Held} ->
        ?assertEqual([A, B], lists:sort(Held)),
        Pid
    after 5000 -> error(session_unavailable)
    end,
    assert_contended(B, [A, B]),
    {true, Unrelated} = acquire(B, unrelated),
    ?assertEqual([A, B], lists:sort(Unrelated)),
    finish_copy(First),
    wait_ring([A, B, C]),
    assert_contended(B, [A, B]),
    finish_copy(Second),
    wait_ring(Nodes),
    assert_contended(D, [A, B]),
    Owner ! release,
    ?assertEqual({value, {true, [A, B]}}, rpc:nb_yield(Pending, 5000)),
    [begin
        ?assertEqual([], erpc:call(N, ets, lookup, [ekka_locker, session])),
        ?assertMatch({true, _}, acquire(N, session))
    end || N <- Nodes].

t_joiners_can_form_quorum(Config) ->
    [A, B, C] = proplists:get_value(nodes, Config),
    First = start_copy(B, A),
    wait_joining(A, B),
    ?assertEqual({true, [A]}, acquire(A, session)),
    Second = start_copy(C, A),
    wait_joining(A, C),
    %% The final two-node quorum could consist entirely of B and C.
    ?assertEqual({false, [{A, incomplete_membership}]}, acquire(A, session)),
    ?assertEqual([], erpc:call(A, ets, lookup, [ekka_locker, session])),
    finish_copy(First),
    wait_ring([A, B]),
    {true, Held} = acquire(A, session),
    ?assertEqual([A, B], lists:sort(Held)),
    finish_copy(Second),
    wait_ring([A, B, C]),
    ?assertMatch({true, [_, _]}, acquire(C, session)).

t_heal_without_identity(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, join, [A]),
    wait_ring([A, B]),
    pause_reboot(B, fun ekka:start/0),
    Ref = rpc:async_call(B, ekka_cluster, heal, [shutdown_and_reboot]),
    Worker = receive {rebooting, Pid} -> Pid after 5000 -> error(reboot_timeout) end,
    %% Restart the observer so it cannot reuse B's pre-partition identity.
    ok = erpc:call(A, ekka, stop, []),
    ok = erpc:call(A, ekka, start, []),
    wait_until(fun() -> lists:member(B, erpc:call(A, ekka_membership, nodelist, [up])) end),
    ?assertMatch(#member{status = up, guid = undefined, mnesia = running},
                 erpc:call(A, ekka_membership, lookup_member, [B])),
    ?assertNot(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    ?assertEqual({false, [{A, incomplete_membership}]}, acquire(A, session)),
    Worker ! proceed,
    ?assertEqual({value, ok}, rpc:nb_yield(Ref, 10000)),
    wait_ring([A, B]),
    ?assertMatch({true, _}, acquire(A, session)).

t_delayed_reboot(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Parent = self(),
    Guard = fun
        (_, [], _) -> {error, busy};
        (_, [_], Action) ->
            {Pid, MRef} = spawn_monitor(fun() -> exit({copied, Action()}) end),
            receive
                {'DOWN', MRef, process, Pid, Reason} -> {copied, Result} = Reason
            end,
            Parent ! {copied, self()},
            receive unlock -> Result after 10000 -> error(guard_timeout) end
    end,
    ok = erpc:call(B, ekka, callback, [membership_guard, Guard]),
    pause_reboot(B, fun ekka:start_for_application/0),
    {Worker, Ref} = start_copy(B, A),
    wait_joining(A, B),
    Worker ! continue,
    Joiner = receive {copied, Pid} -> Pid after 5000 -> error(copy_timeout) end,
    assert_pending_join(A, B),
    ?assertEqual({error, {guard_refused, busy}},
                 erpc:call(B, ekka_mnesia, start_for_application, [])),
    Joiner ! unlock,
    receive {rebooting, Joiner} -> ok after 5000 -> error(reboot_timeout) end,
    assert_pending_join(A, B),
    Joiner ! proceed,
    ?assertEqual({value, ok}, rpc:nb_yield(Ref, 10000)),
    wait_ring([A, B]),
    ?assertEqual(undefined, erpc:call(B, application, get_env, [ekka, joined_mnesia])),
    ?assertNot(erpc:call(B, ekka_mnesia, joining_cluster, [A])).

assert_pending_join(A, B) ->
    ?assert(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    #member{ltime = Stamp} = erpc:call(A, ekka_membership, lookup_member, [B]),
    wait_until(fun() ->
        #member{status = joining, ltime = Current} = erpc:call(A, ekka_membership, lookup_member, [B]),
        Current =/= Stamp
    end),
    ?assertEqual({true, [A]}, acquire(A, session)).

t_guard_failure_after_copy(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Guard = fun(_, _, Action) ->
        {joined, _} = Action(),
        {error, guard_failed}
    end,
    ok = erpc:call(B, ekka, callback, [membership_guard, Guard]),
    {Worker, Ref} = start_copy(B, A),
    wait_joining(A, B),
    Worker ! continue,
    ?assertEqual({value, {error, guard_failed}}, rpc:nb_yield(Ref, 5000)),
    ?assertEqual(undefined, erpc:call(B, application, get_env, [ekka, joined_mnesia])),
    ?assertNot(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    wait_until(fun() -> acquire(A, session) =:= {false, [{A, incomplete_membership}]} end).

t_reconnect_during_copy(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Copy = start_copy(B, A),
    wait_joining(A, B),
    #member{ltime = Stamp} = erpc:call(A, ekka_membership, lookup_member, [B]),
    %% A disconnect invalidates the exemption even if the same copy is still running.
    ok = erpc:call(A, fun() ->
        ekka_membership:mnesia_down(B),
        ekka_membership:node_down(B),
        ekka_membership:mnesia_up(B),
        whereis(ekka_membership) ! {check_join, B, Stamp},
        _ = sys:get_state(ekka_membership),
        ok
    end),
    ?assert(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    ?assertEqual({false, [{A, incomplete_membership}]}, acquire(A, session)),
    finish_copy(Copy),
    wait_ring([A, B]),
    ?assertMatch({true, _}, acquire(A, session)).

t_unconfirmed_join(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Parent = self(),
    ok = erpc:call(B, meck, new, [ekka_mnesia, [no_link, passthrough]]),
    ok = erpc:call(B, meck, expect, [ekka_mnesia, joining_cluster, fun(_) ->
        Parent ! checking,
        timer:sleep(2000),
        true
    end]),
    ok = erpc:call(A, ekka_membership, mnesia_up, [B]),
    receive checking -> ok after 5000 -> error(probe_timeout) end,
    ?assertMatch(#member{status = up, guid = undefined},
                 erpc:call(A, ekka_membership, lookup_member, [B])),
    ?assertEqual({false, [{A, incomplete_membership}]}, acquire(A, session)),
    gen_server:cast({ekka_membership, A}, {joining, B}),
    _ = sys:get_state({ekka_membership, A}),
    ?assertMatch(#member{status = up, guid = undefined},
                 erpc:call(A, ekka_membership, lookup_member, [B])).

t_aborted_copy(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    {Worker, Ref} = start_copy(B, A),
    wait_joining(A, B),
    ?assertEqual({true, [A]}, acquire(A, session)),
    ?assert(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    ?assertNot(erpc:call(B, ekka_mnesia, joining_cluster, [node()])),
    exit(Worker, kill),
    ?assertMatch({value, {badrpc, _}}, rpc:nb_yield(Ref, 5000)),
    ?assertNot(erpc:call(B, ekka_mnesia, joining_cluster, [A])),
    wait_until(fun() -> acquire(A, session) =:= {false, [{A, incomplete_membership}]} end),
    ?assertMatch(#member{status = up, guid = undefined},
                 erpc:call(A, ekka_membership, lookup_member, [B])).

t_unknown_member_during_join(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Copy = start_copy(B, A),
    wait_joining(A, B),
    %% An unrelated member coming back without an identity still blocks the ring.
    Unknown = 'unknown@127.0.0.1',
    ok = erpc:call(A, ekka_membership, mnesia_up, [Unknown]),
    wait_until(fun() -> lists:member(Unknown, erpc:call(A, ekka_membership, nodelist, [up])) end),
    ?assertEqual({false, [{A, incomplete_membership}]}, acquire(A, session)),
    ok = erpc:call(A, ekka_membership, node_down, [Unknown]),
    wait_ring([A]),
    ?assertEqual({true, [A]}, acquire(A, session)),
    finish_copy(Copy),
    wait_ring([A, B]).

assert_contended(Node, Held) ->
    Ring = erpc:call(Node, ekka_membership, ring, [up]),
    Expected = [N || N <- ekka_ring:find_nodes(session, Ring), lists:member(N, Held)],
    {false, Conflicts} = acquire(Node, session),
    ?assertNotEqual([], Expected),
    ?assertEqual(lists:sort(Expected), lists:sort(Conflicts)).

acquire(Node, Id) ->
    erpc:call(Node, fun() ->
        case ekka_locker:acquire(ekka_locker, Id, quorum) of
            {true, _} = Result ->
                {true, _} = ekka_locker:release(ekka_locker, Id, quorum),
                Result;
            Failure -> Failure
        end
    end).

hold_session(Parent) ->
    {true, Nodes} = ekka_locker:acquire(ekka_locker, session, quorum),
    {true, _} = ekka_locker:acquire(ekka_locker, reentrant, quorum),
    Parent ! {held, self(), Nodes},
    receive release -> ok after 20000 -> error(release_timeout) end,
    {true, New} = ekka_locker:acquire(ekka_locker, reentrant, quorum),
    {true, All} = ekka_locker:release(ekka_locker, reentrant, quorum),
    ?assertEqual(lists:usort(Nodes ++ New), lists:sort(All)),
    {true, Released} = ekka_locker:release(ekka_locker, session, quorum),
    {true, lists:sort(Released)}.

pause_reboot(Node, Start) ->
    Parent = self(),
    Reboot = fun() ->
        Parent ! {rebooting, self()},
        receive proceed -> Start() after 10000 -> error(reboot_timeout) end
    end,
    ok = erpc:call(Node, ekka, callback, [reboot, Reboot]).

start_copy(From, Target) ->
    App = {application, quorum_copy, [{vsn, "1"}, {modules, [?MODULE]}, {env, [{test, self()}]}]},
    ok = erpc:call(From, application, load, [App]),
    Ref = rpc:async_call(From, ekka, join, [Target]),
    receive {copying, Pid} when node(Pid) =:= From -> {Pid, Ref}
    after 10000 -> error({copy_timeout, From, rpc:nb_yield(Ref, 0)})
    end.

pause_copy() ->
    {ok, Parent} = application:get_env(quorum_copy, test),
    Parent ! {copying, self()},
    receive continue -> ok after 20000 -> error(copy_timeout) end.

finish_copy({Pid, Ref}) ->
    Pid ! continue,
    ?assertEqual({value, ok}, rpc:nb_yield(Ref, 10000)).

wait_joining(Node, Peer) ->
    wait_until(fun() ->
        case erpc:call(Node, ekka_membership, lookup_member, [Peer]) of
            #member{status = joining, mnesia = running, guid = undefined} -> true;
            _ -> false
        end
    end).

wait_ring(Nodes) ->
    wait_until(fun() ->
        lists:all(fun(N) ->
            Ring = erpc:call(N, ekka_membership, ring, [up]),
            Nodes =:= lists:sort([M#member.node || M <- Ring])
                andalso lists:all(fun(#member{guid = G, hash = H}) ->
                    G =/= undefined andalso is_integer(H)
                end, Ring)
        end, Nodes)
    end).

wait_until(Check) ->
    snabbkaffe:retry(50, 100, fun() -> ?assert(Check()) end).
