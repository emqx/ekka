-module(ekka_member_admission_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(STATE, ekka_member_state).
-define(SNAP, ekka_member_snapshot).
-define(GATE, ekka_member_admission).
-define(HELPER, ekka_member_state_SUITE).

suite() -> [{timetrap, {seconds, 90}}].
all() -> ekka_ct:all(?MODULE).

init_per_testcase(_, Config) ->
    A = start(admission_a),
    C = start(admission_c),
    [{nodes, [A,C]} | Config].

end_per_testcase(_, Config) ->
    [ekka_ct:stop_slave(N) || N <- proplists:get_value(nodes, Config)],
    ok.

start(Name) ->
    N = ekka_ct:start_slave(node, Name),
    callbacks(N),
    ok = erpc:call(N, ekka, start, []),
    ?HELPER:await_enabled(N),
    ?HELPER:await(fun() ->
        case erpc:call(N, ?SNAP, read, []) of
            {ok, #{members := #{N := {active, 1}}}} -> true;
            _ -> false
        end
    end),
    N.

callbacks(N) ->
    ok = erpc:call(N, ekka, callback, [membership_guard, fun ?HELPER:guard/3]),
    ok = erpc:call(N, ekka, callback, [removal_lock, fun ?HELPER:lock/4]).

dir(N) -> erpc:call(N, ekka_mnesia, data_dir, []).
file(Dir) -> filename:join(Dir, "ekka_member_snapshot").

saved(Dir) ->
    {ok, <<"EKMS", 1, CRC:32, Bytes/binary>>} = file:read_file(file(Dir)),
    ?assertEqual(CRC, erlang:crc32(Bytes)),
    binary_to_term(Bytes).

old_member(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    ok = erpc:call(C, ekka, join, [A]),
    Dir = dir(C),
    ok = ?HELPER:stop_clean(C),
    ok = erpc:call(A, ekka, force_leave, [C]),
    ?assertMatch({ok, {_, C, removed, 2, {_, removed}, _}}, erpc:call(A, ?STATE, lookup, [C])),
    {A, C, Dir, Id}.

watch_start(C) ->
    Test = self(),
    ok = erpc:call(C, meck, new, [mnesia, [passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [mnesia, start, fun() ->
        Test ! {starting_mnesia, node()},
        meck:passthrough([])
    end]),
    ok = erpc:call(C, meck, expect, [mnesia, stop, fun() ->
        Status = mnesia_lib:is_running(),
        Result = meck:passthrough([]),
        Test ! {stopped_mnesia, node(), Status, mnesia:system_info(is_running),
                ekka_member_admission:status()},
        Result
    end]).

reject_start(C, Stage) ->
    watch_start(C),
    true = monitor_node(C, true),
    erpc:cast(C, ekka, start, []),
    receive
        {stopped_mnesia, C, Previous, no, {error, {member_rejected, Reason}}} ->
            ?assertEqual(Stage, Previous),
            receive {starting_mnesia, C} -> ?assertEqual(yes, Stage)
            after 0 -> ?assertEqual(no, Stage)
            end,
            down(C),
            Reason
    after 10000 -> error({not_rejected, C, Stage})
    end.

down(N) ->
    receive {nodedown, N} -> ok after 10000 -> error({still_running, N}) end.

t_precheck(Config) ->
    {A, C, Dir, Id} = old_member(Config),
    Schema = filename:join(Dir, "schema.DAT"),
    Original = file:read_file(Schema),
    ?assertMatch({ok, _}, Original),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({expired, Id, 1, {removed, 2}}, reject_start(C, no)),
    ?assertEqual(Original, file:read_file(Schema)),
    ?assertMatch(#{local_generation := 1, members := #{C := {removed, 2}}}, saved(Dir)),
    ok = ?HELPER:stop_clean(A),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({expired, Id, 1, {removed, 2}}, reject_start(C, no)).

t_replaced_directory(Config) ->
    {A, C, Dir, Id} = old_member(Config),
    Old = Dir ++ ".old",
    New = Dir ++ ".new",
    ok = file:rename(Dir, Old),
    C = start(admission_c),
    ok = erpc:call(C, ekka, join, [A]),
    ?assertEqual({required, 3}, erpc:call(C, ?STATE, cleanup, [C])),
    ok = ?HELPER:stop_clean(C),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, ekka, start, []),
    ok = erpc:call(C, ?GATE, observe, [Id, 3, {removed, 2}]),
    ?assertEqual({Id, 3, {active, 3}}, erpc:call(C, ?GATE, current, [C])),
    ok = ?HELPER:stop_clean(C),
    ok = file:rename(Dir, New),
    ok = file:rename(Old, Dir),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({expired, Id, 1, {active, 3}}, reject_start(C, no)),
    ?assertMatch(#{local_generation := 1, members := #{C := {active, 3}}}, saved(Dir)),
    ?assertMatch({ok, {_, C, active, 3, undefined, _}}, erpc:call(A, ?STATE, lookup, [C])),
    ?assertEqual(true, erpc:call(A, ?STATE, member, [C])),
    ok = file:rename(Dir, Old),
    ok = file:rename(New, Dir),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, ekka, start, []),
    ?assertEqual({Id, 3, {active, 3}}, erpc:call(C, ?GATE, current, [C])).

t_postcheck(Config) ->
    [_, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(C),
    Dir = dir(C),
    ok = erpc:call(C, ekka, stop, []),
    ok = erpc:call(C, mnesia, dirty_write, [{?STATE, C, removed, 2, undefined, #{}}]),
    stopped = erpc:call(C, mnesia, stop, []),
    ok = ekka_ct:stop_slave(C),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({expired, Id, 1, {removed, 2}}, reject_start(C, yes)),
    ?assertMatch(#{local_generation := 1, members := #{C := {removed, 2}}}, saved(Dir)).

t_missing_identity(Config) ->
    [_, C] = proplists:get_value(nodes, Config),
    Dir = dir(C),
    Id = ?HELPER:cookie(C),
    ok = ?HELPER:stop_clean(C),
    ok = file:rename(file(Dir), Dir ++ ".saved"),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({missing_identity, Id}, reject_start(C, yes)),
    ?assertNot(filelib:is_file(file(Dir))),
    ?assert(filelib:is_file(filename:join(Dir, "schema.DAT"))).

t_read_denied(Config) ->
    [_, C] = proplists:get_value(nodes, Config),
    Dir = dir(C),
    Path = file(Dir),
    ok = ?HELPER:stop_clean(C),
    {ok, Original} = file:read_file(Path),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, meck, new, [file, [unstick, passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [file, read_file, fun
        (File) when File =:= Path -> {error, eacces};
        (File) -> meck:passthrough([File])
    end]),
    ?assertEqual({read_snapshot, Path, eacces}, reject_start(C, no)),
    ?assertEqual({ok, Original}, file:read_file(Path)),
    ?assert(filelib:is_file(filename:join(Dir, "schema.DAT"))).

t_corrupt_and_orphan(Config) ->
    [_, C] = proplists:get_value(nodes, Config),
    Dir = dir(C),
    ok = ?HELPER:stop_clean(C),
    Path = file(Dir),
    {ok, Original} = file:read_file(Path),
    ok = file:write_file(Path, <<"EKMS", 1, 0:32, 42>>),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({invalid_snapshot, Path, checksum_mismatch}, reject_start(C, no)),
    ok = file:rename(Dir, Dir ++ ".bad"),
    ok = file:make_dir(Dir),
    ok = file:write_file(Path, Original),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({orphan_snapshot, Path}, reject_start(C, no)).

t_foreign_identity(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Dir = dir(C),
    Id = ?HELPER:cookie(C),
    Other = ?HELPER:cookie(A),
    ok = erpc:call(C, ekka, stop, []),
    Source = {standalone, Id, erpc:call(C, ?SNAP, read, [])},
    ok = erpc:call(C, ?SNAP, begin_join, [Source, Other]),
    ok = erpc:call(C, ?SNAP, complete_join, [Other, 1]),
    stopped = erpc:call(C, mnesia, stop, []),
    ok = ekka_ct:stop_slave(C),
    C = ?HELPER:restart_vm(C),
    ?assertEqual({wrong_cluster, Id, Other}, reject_start(C, yes)),
    ?assertMatch(#{cluster_id := Other}, saved(Dir)).

t_bounded_precheck(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Dir = dir(C),
    Id = ?HELPER:cookie(C),
    ok = ?HELPER:stop_clean(C),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A]}]}]),
    ?assertEqual(unknown, erpc:call(A, ?GATE, evidence, [Id, C])),
    ok = erpc:call(C, ?GATE, precheck, []),
    Test = self(),
    ?HELPER:join_hook(A, ?GATE, evidence, fun(Cluster, N) ->
        Test ! {thrown, Cluster, N},
        meck:exception(throw, {ok, {removed, 2}})
    end),
    ok = erpc:call(C, ?GATE, precheck, []),
    receive {thrown, Id, C} -> ok after 0 -> error(no_probe) end,
    ok = erpc:call(A, meck, expect, [?GATE, evidence, fun(Cluster, N) ->
        Test ! {probed, Cluster, N},
        receive timeout_reply -> {ok, {removed, 2}} after 8000 -> unknown end
    end]),
    ok = erpc:call(C, ekka, start, [], 6000),
    receive {probed, Id, C} -> ok after 0 -> error(no_probe) end,
    ?assertEqual([C], erpc:call(C, mnesia, system_info, [db_nodes])),
    ?assertMatch(#{cluster_id := Id, local_generation := 1, members := #{C := {active, 1}}}, saved(Dir)).
