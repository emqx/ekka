-module(ekka_join_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include("ekka.hrl").

-copy_mnesia({pause_copy, []}).

suite() -> [{timetrap, {seconds, 60}}].
all() -> ekka_ct:all(?MODULE).

init_per_testcase(Case, Config) ->
    Nodes = [start_peer(Name, Case) || Name <- [join_a, join_b, join_c, join_d]],
    [{nodes, Nodes} | Config].

start_peer(join_c, Case) when Case =:= t_late_seed_changes_target; Case =:= t_late_seed_same_target ->
    ekka_ct:start_slave(node, join_c);
start_peer(Name, _) ->
    Node = ekka_ct:start_slave(ekka, Name),
    ok = ekka_ct:wait_running(Node),
    Node.

end_per_testcase(_, Config) ->
    [catch ekka_ct:stop_slave(N) || N <- proplists:get_value(nodes, Config)],
    ok.

t_election(Config) ->
    [A, B, C, D] = proplists:get_value(nodes, Config),
    ?assertEqual(error, discover(A, [])),
    ?assertEqual(ignore, discover(A, [A])),
    ?assertEqual(ignore, discover(A, [A, A])),
    ?assertEqual(ok, discover(A, [B, A, B])),
    assert_view(A, [A]),
    %% B and C found each other before seeing the older singleton A.
    ?assertEqual(ok, discover(C, [C, B])),
    assert_view(C, [B, C]),
    ?assertEqual(ignore, discover(B, [A, B, C, D])),
    assert_view(B, [B, C]),
    ?assertEqual(ok, discover(A, [A, B, C, D])),
    [assert_view(N, [A, B, C]) || N <- [A, B, C]],
    assert_view(D, [D]).

t_external_seed(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    ?assertEqual(ok, discover(A, [B])),
    assert_view(A, [A, B]),
    ok = ekka_ct:stop_slave(B),
    ?assertEqual(ignore, discover(A, [C])),
    assert_view(A, [A, B]),
    assert_view(C, [C]).

t_join_skips_stopped_mnesia(Config) ->
    [A, B, D, X] = proplists:get_value(nodes, Config),
    [ok = erpc:call(N, ekka, join, [D]) || N <- [A, B]],
    [begin
        ok = erpc:call(N, ekka, stop, []),
        ok = erpc:call(N, ekka_mnesia, ensure_stopped, [])
    end || N <- [A, B]],
    ok = ekka_autoheal_SUITE:wait_until(fun() ->
        erpc:call(D, ekka_mnesia, cluster_view, []) =:= {[D], [A, B]}
    end, 100),
    true = erpc:call(A, erlang, disconnect_node, [B]),
    %% Querying running_db_nodes on a stopped replica can reconnect it to its peers.
    ok = erpc:call(D, ekka_node_monitor, before_join, [X]),
    ?assertNot(lists:member(B, erpc:call(A, erlang, nodes, []))).

t_join_confirmation_timeout(Config) ->
    [A, B, _, _] = proplists:get_value(nodes, Config),
    Parent = self(),
    mock(A, ekka_node_monitor, before_join, fun(Joiner) ->
        Parent ! {checking, Joiner, self()},
        receive continue -> ok after 10000 -> error(timeout) end
    end),
    Pending = rpc:async_call(B, ekka, join, [A]),
    Worker = receive {checking, B, Pid} -> Pid after 5000 -> error(no_check) end,
    try
        ?assertEqual({value, ok}, rpc:nb_yield(Pending, 5000)),
        [assert_view(N, [A, B]) || N <- [A, B]]
    after
        Worker ! continue
    end.

t_stale_discovery(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    {Pid, Pending} = pause_join(B, A, ekka_cluster, join, [A, auto]),
    ok = rpc:call(C, ekka, join, [B]),
    Pid ! continue,
    ?assertEqual({value, ignore}, rpc:nb_yield(Pending, 5000)),
    assert_view(A, [A]),
    [assert_view(N, [B, C]) || N <- [B, C]].

t_stale_target(Config) ->
    Nodes = [A, B, C, D] = proplists:get_value(nodes, Config),
    Monitor = rpc:call(C, erlang, whereis, [mnesia_monitor]),
    ?assert(is_pid(Monitor)),
    %% Only D's membership changes in C's view while C waits to join B.
    {Pid, Pending} = pause_discovery(C, B, [B, C, D]),
    ?assertEqual(ok, discover(D, Nodes)),
    assert_view(D, [A, D]),
    Pid ! continue,
    ?assertEqual({value, error}, rpc:nb_yield(Pending, 5000)),
    ?assertEqual(Monitor, rpc:call(C, erlang, whereis, [mnesia_monitor])),
    assert_view(C, [C]),
    assert_view(B, [B]),
    assert_free(C),
    assert_free(B),
    ?assertEqual(ok, discover(C, Nodes)),
    ?assertEqual(ok, discover(B, Nodes)),
    [assert_view(N, Nodes) || N <- Nodes].

t_recovered_seed(Config) ->
    Nodes = [A, B, C, _] = proplists:get_value(nodes, Config),
    mock(C, ekka_node, is_aliving, fun
        (N) when N =:= A -> false;
        (N) -> meck:passthrough([N])
    end),
    {Pid, Pending} = pause_discovery(C, B, Nodes),
    ok = rpc:call(C, meck, unload, [ekka_node]),
    Pid ! continue,
    ?assertEqual({value, error}, rpc:nb_yield(Pending, 5000)),
    assert_view(C, [C]),
    assert_view(B, [B]),
    ?assertEqual(ok, discover(C, Nodes)),
    assert_view(C, [A, C]).

t_seed_connects_during_recheck(Config) ->
    [A, B, _, _] = proplists:get_value(nodes, Config),
    X = 'reconnecting@127.0.0.1',
    {Pid, Pending} = pause_discovery(B, A, [A, B, X]),
    Parent = self(),
    mock(A, ekka_membership, local_member, fun() ->
        Parent ! {rechecking, self()},
        receive continue -> meck:passthrough([]) after 10000 -> error(timeout) end
    end),
    Pid ! continue,
    Worker = receive {rechecking, P} -> P after 5000 -> error(no_recheck) end,
    X = ekka_ct:start_slave(node, reconnecting),
    try
        ?assertEqual(pong, rpc:call(B, net_adm, ping, [X])),
        Worker ! continue,
        ?assertEqual({value, error}, rpc:nb_yield(Pending, 5000)),
        assert_view(B, [B]),
        assert_free(A),
        assert_free(B)
    after
        ekka_ct:stop_slave(X)
    end.

t_slow_offline_seeds(Config) ->
    [A, B, _, _] = proplists:get_value(nodes, Config),
    X = 'slow_x@127.0.0.1',
    Y = 'slow_y@127.0.0.1',
    mock(B, ekka_node, is_aliving, fun
        (N) when N =:= X; N =:= Y -> timer:sleep(2650), false;
        (N) -> meck:passthrough([N])
    end),
    %% Discovery keeps retrying offline seeds even after a successful join.
    ?assertEqual(error, discover(B, [A, B, X, Y])),
    [assert_view(N, [A, B]) || N <- [A, B]],
    [?assertEqual(1, rpc:call(B, meck, num_calls, [ekka_node, is_aliving, [N]])) || N <- [X, Y]].

t_fresh_seed(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    X = ekka_ct:start_slave(node, fresh_seed),
    try
        Seeds = [A, B, C, X],
        ?assertEqual(pong, rpc:call(B, net_adm, ping, [X])),
        ?assertEqual(no, rpc:call(X, mnesia, system_info, [is_running])),
        ?assertEqual(error, discover(B, [X])),
        assert_view(B, [B]),
        ?assertEqual(ok, discover(B, Seeds)),
        assert_view(B, [A, B]),
        ?assertEqual(ok, discover(C, Seeds)),
        assert_view(C, [A, B, C]),
        ok = rpc:call(X, ekka, start, []),
        ?assertEqual(ok, discover(X, Seeds)),
        [assert_view(N, Seeds) || N <- Seeds]
    after
        ekka_ct:stop_slave(X)
    end.

t_fresh_seed_forms_cluster(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    X = ekka_ct:start_slave(node, late_seed),
    try
        Seeds = [A, B, X],
        {Pid, Pending} = pause_discovery(B, A, Seeds),
        ok = rpc:call(X, ekka, start, []),
        ok = rpc:call(X, ekka, join, [C]),
        Pid ! continue,
        ?assertEqual({value, error}, rpc:nb_yield(Pending, 5000)),
        assert_view(A, [A]),
        assert_view(B, [B]),
        ?assertEqual(ok, discover(B, Seeds)),
        assert_view(B, [B, C, X])
    after
        ekka_ct:stop_slave(X)
    end.

t_late_seed_changes_target(Config) ->
    Nodes = [A, B, C, D] = proplists:get_value(nodes, Config),
    %% C starts later, but its clock puts it ahead of A in the election.
    #member{guid = Guid} = rpc:call(A, ekka_membership, local_member, []),
    Earlier = ekka_guid:timestamp(Guid) - 1,
    mock(C, ekka_guid, gen, fun() -> <<Earlier:64, 0:64>> end),
    with_pending_join(Nodes, fun() ->
        ok = rpc:call(C, meck, unload, [ekka_guid]),
        ?assertEqual(error, discover(D, Nodes)),
        assert_view(C, [C]),
        assert_view(D, [D]),
        assert_free(C),
        assert_free(D)
    end),
    assert_view(B, [A, B]),
    ?assertEqual(ok, discover(D, Nodes)),
    ?assertEqual(ok, discover(C, Nodes)),
    [assert_view(N, Nodes) || N <- Nodes].

t_late_seed_same_target(Config) ->
    Nodes = [A, B, C, D] = proplists:get_value(nodes, Config),
    with_pending_join(Nodes, fun() ->
        ?assertEqual(ok, discover(D, Nodes)),
        assert_view(D, [A, D])
    end),
    assert_view(B, [A, B, D]),
    ?assertEqual(ok, discover(C, Nodes)),
    [assert_view(N, Nodes) || N <- Nodes].

%% B has committed to A but has not yet made that choice visible in the schema.
with_pending_join([A, B, C, D] = Nodes, Check) ->
    install_guard(B),
    install_guard(D),
    Args = [ekka_cluster_static, [{seeds, Nodes}]],
    First = pause_prepare(B, ekka_autocluster, discover_and_join, Args),
    try
        ?assertEqual(aborted, probe(A)),
        ok = rpc:call(C, ekka, start, []),
        Check()
    after
        finish_join(First)
    end.

t_failed_cluster_probe(Config) ->
    [A, B, C, D] = proplists:get_value(nodes, Config),
    ok = rpc:call(D, ekka, join, [C]),
    Seeds = [A, B, C],
    stopped = rpc:call(C, mnesia, stop, []),
    ?assertEqual(true, rpc:call(C, mnesia_monitor, use_dir, [])),
    ?assertMatch({[[A], [B], {badrpc, _}], []},
                 rpc:multicall(Seeds, mnesia, table_info, [schema, all_nodes], 5000)),
    ?assertEqual(error, discover(B, [C])),
    ?assertEqual(error, discover(B, Seeds)),
    assert_view(A, [A]),
    assert_view(B, [B]),
    ok = rpc:call(C, ekka_mnesia, ensure_started, []),
    ok = erpc:call(C, mnesia, wait_for_tables, [[ekka_member_state], 5000]),
    ?assertEqual(ok, discover(B, Seeds)),
    assert_view(B, [B, C, D]).

t_incomplete_member_list(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    Seeds = [A, B, C],
    mock(A, ekka_membership, local_member, fun() -> exit(membership_unavailable) end),
    ?assertEqual(error, discover(C, Seeds)),
    assert_view(C, [C]),
    OtherMember = rpc:call(B, ekka_membership, local_member, []),
    [begin
        ok = rpc:call(A, meck, expect, [ekka_membership, local_member, fun() -> Reply end]),
        ?assertEqual(error, discover(C, Seeds)),
        assert_view(C, [C])
    end || Reply <- [false, #member{node = A}, OtherMember]],
    ok = rpc:call(A, meck, unload, [ekka_membership]),
    ?assertEqual(ok, discover(C, Seeds)),
    assert_view(C, [A, C]),
    assert_view(B, [B]).

t_unavailable_cluster_member(Config) ->
    [A, B, C, D] = proplists:get_value(nodes, Config),
    ok = rpc:call(D, ekka, join, [C]),
    mock(C, ekka_membership, local_member, fun() -> exit(membership_unavailable) end),
    ?assertEqual(error, discover(B, [A, B, C, D])),
    assert_view(B, [B]),
    ok = rpc:call(C, meck, unload, [ekka_membership]),
    ok = rpc:call(C, application, stop, [ekka]),
    %% C is the only visible cluster member. Do not fall back to A.
    ?assertEqual(error, discover(B, [A, B, C])),
    assert_view(B, [B]),
    ?assertEqual(ok, discover(B, [A, B, C, D])),
    assert_view(B, [B, C, D]).

t_retry_busy_target(Config) ->
    [A, B, _, _] = proplists:get_value(nodes, Config),
    Parent = self(),
    Guard = fun(_, _, Action) ->
        Result = Action(),
        Parent ! {attempt, self(), Result},
        Result
    end,
    ok = rpc:call(B, ekka, callback, [membership_guard, Guard]),
    ok = rpc:call(B, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A]}]}]),
    Lock = {{ekka_join, A}, {outgoing, self()}},
    true = global:set_lock(Lock, [A], 0),
    Worker = try
        ok = rpc:call(B, ekka, autocluster, []),
        Pid = receive {attempt, P, {error, {join_busy, A}}} -> P after 5000 -> error(not_busy) end,
        assert_free(B),
        assert_view(B, [B]),
        ?assert(ekka:is_running(B, ekka)),
        Pid
    after
        global:del_lock(Lock, [A])
    end,
    Ref = monitor(process, Worker),
    receive {'DOWN', Ref, process, Worker, normal} -> ok after 15000 -> error(no_retry) end,
    [assert_view(N, [A, B]) || N <- [A, B]].

t_shared_target(Config) ->
    [A, B, C, D] = proplists:get_value(nodes, Config),
    [install_guard(N) || N <- [A, B, C, D]],
    Seeds = [B, C, D],
    First = start_copy(C, Seeds),
    assert_view(C, [B, C]),
    ?assertEqual(undefined, rpc:call(C, erlang, whereis, [ekka_membership])),
    Second = start_copy(D, Seeds),
    assert_busy(B, A, B),
    finish_join(First),
    assert_busy(B, A, B),
    finish_join(Second),
    assert_free(B),
    ?assertEqual(ignore, rpc:call(B, ekka_cluster, join, [A, auto])),
    [assert_view(N, [B, C, D]) || N <- [B, C, D]],
    assert_view(A, [A]).

t_outgoing_blocks_incoming(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    install_guard(B),
    install_guard(C),
    Reboot = fun() ->
        assert_free(A),
        assert_free(B),
        ?assertEqual(free, global:trans({{route_cleanup, B}, make_ref()}, fun() -> free end, [B], 0)),
        ekka:start_for_application()
    end,
    ok = rpc:call(B, ekka, callback, [reboot, Reboot]),
    Pending = pause_prepare(B, ekka, join, [A]),
    assert_busy(C, B, B),
    assert_busy(A, B, A),
    assert_free(C),
    assert_view(C, [C]),
    finish_join(Pending),
    assert_free(A),
    assert_view(B, [A, B]).

t_guard_order(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    install_guard(B),
    Lock = {{route_cleanup, B}, self()},
    true = global:set_lock(Lock, [B], 0),
    try
        ?assertEqual({error, {route_cleanup_busy, B}}, rpc:call(B, ekka, join, [A], 3000)),
        assert_free(B),
        assert_free(A),
        ok = rpc:call(C, ekka, join, [B]),
        assert_view(B, [B, C])
    after
        global:del_lock(Lock, [B])
    end.

t_release_on_failure(Config) ->
    [A, B, C, _] = proplists:get_value(nodes, Config),
    ok = erpc:call(A, fun() ->
        ?assertError(failed_prepare, ekka_mnesia:join_cluster(B, fun() -> error(failed_prepare) end))
    end),
    assert_free(A),
    assert_free(B),
    Parent = self(),
    Holder = spawn(A, fun() ->
        ekka_mnesia:join_cluster(B, fun() ->
            Parent ! {locked, self()},
            receive stop -> ignore end
        end)
    end),
    receive {locked, Holder} -> ok after 5000 -> error(not_locked) end,
    assert_busy(B, A, B),
    assert_busy(A, C, A),
    assert_free(C),
    exit(Holder, kill),
    [wait_free(N, 100) || N <- [A, B]].

discover(Node, Seeds) ->
    rpc:call(Node, ekka_autocluster, discover_and_join, [ekka_cluster_static, [{seeds, Seeds}]]).

mock(Node, Mod, Fun, Expectation) ->
    ok = rpc:call(Node, meck, new, [Mod, [no_link, passthrough]]),
    ok = rpc:call(Node, meck, expect, [Mod, Fun, Expectation]).

pause_discovery(Node, Target, Seeds) ->
    Args = [ekka_cluster_static, [{seeds, Seeds}]],
    pause_join(Node, Target, ekka_autocluster, discover_and_join, Args).

pause_join(Node, Target, Mod, Fun, Args) ->
    Parent = self(),
    Guard = fun(_, [Selected], Action) ->
        Parent ! {selected, self(), Selected},
        receive continue -> Action() after 10000 -> error(timeout) end
    end,
    ok = rpc:call(Node, ekka, callback, [membership_guard, Guard]),
    Pending = rpc:async_call(Node, Mod, Fun, Args),
    Pid = receive {selected, P, Target} -> P after 5000 -> error(not_selected) end,
    ok = rpc:call(Node, application, unset_env, [ekka, {callback, membership_guard}]),
    assert_free(Node),
    assert_free(Target),
    {Pid, Pending}.

assert_view(Node, Expected) ->
    ?assertEqual(lists:sort(Expected), lists:sort(rpc:call(Node, ekka_mnesia, cluster_nodes, [all]))).

install_guard(Node) ->
    Guard = fun(From, Targets, Action) ->
        Lock = {{route_cleanup, From}, self()},
        case global:trans(Lock, Action, [From | Targets], 0) of
            aborted -> {error, {route_cleanup_busy, From}};
            Result -> Result
        end
    end,
    ok = rpc:call(Node, ekka, callback, [membership_guard, Guard]).

assert_busy(From, Target, Busy) ->
    ?assertEqual({error, {join_busy, Busy}}, rpc:call(From, ekka, join, [Target], 3000)),
    ?assert(ekka:is_running(From, ekka)).

assert_free(Node) ->
    ?assertEqual(free, probe(Node)).

probe(Node) ->
    global:trans({{ekka_join, Node}, make_ref()}, fun() -> free end, [Node], 0).

wait_free(Node, 0) -> assert_free(Node);
wait_free(Node, N) ->
    case probe(Node) of
        free -> ok;
        aborted -> timer:sleep(10), wait_free(Node, N - 1)
    end.

pause_prepare(Node, Mod, Fun, Args) ->
    Parent = self(),
    Prepare = fun(join) ->
        Parent ! {prepared, self()},
        receive continue -> application:stop(ekka) after 10000 -> error(timeout) end
    end,
    ok = rpc:call(Node, ekka, callback, [prepare, Prepare]),
    Ref = rpc:async_call(Node, Mod, Fun, Args),
    receive
        {prepared, Pid} when node(Pid) =:= Node -> {Pid, Ref}
    after 5000 -> error({not_prepared, Node, rpc:nb_yield(Ref, 0)})
    end.

%% Pause inside copy_tables, after the schema is visible to the next joiner.
start_copy(From, Seeds) ->
    App = {application, copy_barrier, [{vsn, "1"}, {modules, [?MODULE]}, {env, [{test, self()}]}]},
    ok = rpc:call(From, application, load, [App]),
    Args = [ekka_cluster_static, [{seeds, Seeds}]],
    Ref = rpc:async_call(From, ekka_autocluster, discover_and_join, Args),
    receive
        {copying, Pid} when node(Pid) =:= From -> {Pid, Ref}
    after 5000 -> error({not_copying, From, rpc:nb_yield(Ref, 0)})
    end.

pause_copy() ->
    {ok, Parent} = application:get_env(copy_barrier, test),
    Parent ! {copying, self()},
    receive continue -> ok after 15000 -> error(copy_timeout) end.

finish_join({Pid, Ref}) ->
    Pid ! continue,
    ?assertEqual({value, ok}, rpc:nb_yield(Ref, 10000)).
