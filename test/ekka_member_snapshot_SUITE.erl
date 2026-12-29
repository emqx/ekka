-module(ekka_member_snapshot_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(S, ekka_member_snapshot).
-define(CLUSTER, {{1, 2, 1}, 'creator@localhost'}).

all() -> ekka_ct:all(?MODULE).

init_per_testcase(Case, Config) ->
    Dir = filename:join(proplists:get_value(priv_dir, Config), atom_to_list(Case)),
    ok = file:make_dir(Dir),
    Previous = application:get_env(mnesia, dir),
    ok = application:set_env(mnesia, dir, Dir),
    ?assertEqual(Dir, ekka_mnesia:data_dir()),
    [{previous, Previous}, {dir, Dir} | Config].

end_per_testcase(_, Config) ->
    case proplists:get_value(previous, Config) of
        undefined -> application:unset_env(mnesia, dir);
        {ok, Dir} -> application:set_env(mnesia, dir, Dir)
    end.

path() -> filename:join(ekka_mnesia:data_dir(), "ekka_member_snapshot").

t_snapshot_v1(_) ->
    ?assertEqual(fresh, ?S:inspect()),
    ok = ?S:prepare(?CLUSTER),
    ?assertMatch({error, {orphan_snapshot, _}}, ?S:inspect()),
    Self = node(),
    ok = ?S:observe(?CLUSTER, #{Self => {active, 1}}),
    ok = ?S:observe(?CLUSTER, #{Self => {active, 3}}),
    {ok, <<"EKMS", 1, CRC:32, Raw/binary>> = Original} = file:read_file(path()),
    ?assertEqual(erlang:crc32(Raw), CRC),
    Expected = #{cluster_id => ?CLUSTER, node => Self, local_generation => 1,
                 joining => false, members => #{Self => {active, 3}}},
    ?assertEqual(Expected, binary_to_term(Raw)),
    ?assertEqual({ok, Expected}, ?S:read()),
    ?assertEqual({error, wrong_cluster}, ?S:observe({{1, 3, 1}, Self}, #{Self => {removed, 4}})),
    ?assertEqual({error, incompatible_preparation}, ?S:prepare(?CLUSTER)),
    ?assertEqual({ok, Original}, file:read_file(path())),
    [begin
        ok = file:write_file(path(), Bytes),
        ?assertMatch({error, {invalid_snapshot, _, _}}, ?S:read()),
        ?assertMatch({error, _}, ?S:prepare(?CLUSTER)),
        ?assertEqual({ok, Bytes}, file:read_file(path()))
    end || Bytes <- [<<>>, <<"EKMS", 1>>, <<"EKMS", 1, (CRC bxor 1):32, Raw/binary>>,
                     <<"EKMS", 2, CRC:32, Raw/binary>>, encode(<<Raw/binary, 0>>),
                     encode(<<1, 2>>)] ++
                   [encode(term_to_binary(S)) || S <- [Expected#{node := wrong},
                       Expected#{cluster_id := undefined}, Expected#{joining := pending},
                       Expected#{local_generation := 0}, Expected#{local_generation := undefined},
                       Expected#{members := #{Self => {active, 0}}},
                       Expected#{members := #{Self => {unknown, 1}}},
                       Expected#{members := #{{attempt, Self} => {removed, 1}}},
                       Expected#{extra => #{}}]]].

encode(Raw) -> <<"EKMS", 1, (erlang:crc32(Raw)):32, Raw/binary>>.

t_merge_order(_) ->
    Ds = [{active, 1}, {removed, 2}, {active, 3}],
    [begin
        N = list_to_atom("n" ++ integer_to_list(I)),
        ok = ?S:prepare(?CLUSTER),
        ok = ?S:observe(?CLUSTER, #{N => D1}),
        ok = ?S:observe(?CLUSTER, #{N => D2}),
        {ok, #{members := #{N := {State, G} = D}}} = ?S:read(),
        ?assertEqual(lists:last(lists:keysort(2, [D1, D2])), D),
        Other = case State of active -> removed; removed -> active end,
        ?assertMatch({error, {conflicting_decisions, N, _, _}}, ?S:observe(?CLUSTER, #{N => {Other, G}})),
        ?assertMatch({ok, #{members := #{N := D}}}, ?S:read()),
        ok = file:delete(path())
    end || {{D1, D2}, I} <- lists:zip([{A, B} || A <- Ds, B <- Ds], lists:seq(1, 9))].

t_serialized_writes(_) ->
    ok = ?S:prepare(?CLUSTER),
    Test = self(),
    ok = meck:new(ekka_member_snapshot, [passthrough]),
    try
        ok = meck:expect(ekka_member_snapshot, observe, fun(C, Ds) ->
            Test ! {observing, self()},
            meck:passthrough([C, Ds])
        end),
        Parent = self(),
        {P, Ref} = spawn_monitor(fun() ->
            global:trans({?S, self()}, fun() ->
                Parent ! locked,
                receive release -> ok end,
                ok = ?S:observe(?CLUSTER, #{a => {removed, 2}})
            end, [node()])
        end),
        receive locked -> ok after 3000 -> error(lock_timeout) end,
        {Q, R} = spawn_monitor(fun() -> ok = ?S:observe(?CLUSTER, #{b => {active, 3}}) end),
        receive {observing, Q} -> ok after 3000 -> error(observe_timeout) end,
        P ! release,
        receive {'DOWN', Ref, process, P, normal} -> ok after 3000 -> error(first_write) end,
        receive {'DOWN', R, process, Q, normal} -> ok after 5000 -> error(second_write) end,
        ?assertMatch({ok, #{members := #{a := {removed, 2}, b := {active, 3}}}}, ?S:read())
    after meck:unload(ekka_member_snapshot)
    end.

t_atomic_write(_) ->
    ok = ?S:prepare(?CLUSTER),
    Old = ?S:read(),
    Temp = path() ++ ".tmp",
    ok = file:make_dir(Temp),
    ?assertMatch({error, {open_snapshot, Temp, _}}, ?S:observe(?CLUSTER, #{node() => {removed, 2}})),
    ?assertEqual(Old, ?S:read()),
    ?assertMatch({error, {delete_snapshot, Temp, _}}, ?S:after_delete()),
    ?assertEqual(Old, ?S:read()),
    ok = file:del_dir(Temp),
    ok = file:write_file(Temp, <<"partial">>),
    ?assertEqual(Old, ?S:read()),
    ok = ?S:observe(?CLUSTER, #{node() => {removed, 2}}),
    ?assertEqual({error, enoent}, file:read_file(Temp)),
    ?assertNotEqual(Old, ?S:read()),
    ok = file:delete(path()),
    ok = file:write_file(Temp, <<"partial">>),
    ?assertEqual({error, {orphan_snapshot, Temp}}, ?S:inspect()),
    ?assertMatch({error, {incomplete_delete, _, [_]}}, ?S:after_delete()),
    ok = file:write_file(path(), <<"invalid">>),
    ?assertMatch({error, {incomplete_delete, _, [_]}}, ?S:after_delete()),
    ?assertEqual({ok, <<"invalid">>}, file:read_file(path())),
    ?assertEqual({ok, <<"partial">>}, file:read_file(Temp)),
    ok = file:delete(path()),
    ok = file:make_dir(path()),
    ?assertMatch({error, {read_snapshot, _, _}}, ?S:inspect()).

t_cleanup_residue(_) ->
    ok = ?S:prepare(?CLUSTER),
    Snapshot = ?S:read(),
    Dir = filename:join(ekka_mnesia:data_dir(), "app_data"),
    ok = file:make_dir(Dir),
    ?assertMatch({error, {incomplete_delete, _, ["app_data"]}}, ?S:after_delete()),
    ?assertEqual({error, denied}, ?S:after_delete({"app_data", fun ?MODULE:reject/2})),
    ?assertMatch({error, {incomplete_delete, _, ["app_data"]}},
                 ?S:after_delete({"app_data", fun ?MODULE:noop/2})),
    ?assertEqual(Snapshot, ?S:read()),
    ok = file:write_file(path() ++ ".tmp", <<"partial">>),
    ok = ?S:after_delete({"app_data", fun ?MODULE:remove_dir/2}),
    ?assertNot(filelib:is_dir(Dir)),
    ?assertEqual(fresh, ?S:inspect()).

reject(after_delete, _) -> {error, denied}.
noop(after_delete, _) -> ok.
remove_dir(after_delete, Root) -> file:del_dir(filename:join(Root, "app_data")).

t_joining(_) ->
    ok = ?S:prepare(?CLUSTER),
    Target = {{3, 4, 1}, node()},
    ?assertEqual({error, join_source_changed}, ?S:begin_join(missing, Target)),
    {ok, Current} = ?S:read(),
    Old = Current#{members := #{node() => {active, 1}, 'peer@localhost' => {removed, 2}}},
    ?assertEqual({error, join_source_changed}, ?S:begin_join({standalone, ?CLUSTER, {ok, Old}}, ?CLUSTER)),
    ok = ?S:begin_join({standalone, ?CLUSTER, ?S:read()}, Target),
    Temp = path() ++ ".tmp",
    ok = file:write_file(Temp, <<"partial">>),
    ?assertMatch({error, {incomplete_delete, _, [_]}}, ?S:after_delete()),
    ?assertMatch({ok, #{joining := true}}, ?S:read()),
    ok = file:delete(Temp),
    Dir = filename:join(ekka_mnesia:data_dir(), "app_data"),
    ok = file:make_dir(Dir),
    ok = ?S:after_delete({"app_data", fun ?MODULE:remove_dir/2}),
    ?assertNot(filelib:is_dir(Dir)),
    ?assertMatch({error, {incomplete_join, _}}, ?S:inspect()),
    ?assertMatch({ok, #{joining := true, local_generation := undefined}}, ?S:read()),
    ?assertEqual({error, incomplete_join}, ?S:observe(Target, #{node() => {active, 3}})),
    ?assertEqual({error, join_marker_changed}, ?S:complete_join(?CLUSTER, 3)),
    ok = ?S:complete_join(Target, 3),
    ?assertMatch({ok, #{joining := false, local_generation := 3, cluster_id := Target}}, ?S:read()),
    ?assertEqual({error, join_marker_changed}, ?S:complete_join(Target, 5)),
    ok = ?S:after_delete(),
    ?assertEqual(fresh, ?S:inspect()).

t_snapshot_cold_read(_) ->
    Name = cold_snapshot,
    N = ekka_member_admission_SUITE:start(Name),
    try
        Dir = erpc:call(N, ekka_mnesia, data_dir, []),
        Id = ekka_member_state_SUITE:cookie(N),
        Historical = list_to_atom("removed" ++ integer_to_list(erlang:unique_integer([positive])) ++ "@host"),
        Members = #{Historical => {removed, 2}, N => {active, 1}},
        ok = erpc:call(N, ?S, observe, [Id, Members]),
        ok = ekka_member_state_SUITE:stop_clean(N),
        N = ekka_ct:start_slave(node, Name),
        ?assertEqual(Dir, erpc:call(N, ekka_mnesia, data_dir, [])),
        ?assertEqual(no, erpc:call(N, mnesia, system_info, [is_running])),
        ?assertMatch({ok, #{node := N, cluster_id := Id, local_generation := 1,
                           members := Members, joining := false}},
                     erpc:call(N, ?MODULE, cold_read, [atom_to_binary(Historical)])),
        ok = ekka_ct:stop_slave(N),
        N = ekka_member_state_SUITE:restart_vm(N),
        ok = erpc:call(N, ?MODULE, cold_start, [atom_to_binary(Historical)], 15000),
        ?assertMatch({ok, {_, Historical, removed, 2, undefined, #{}}},
                     erpc:call(N, ekka_member_state, lookup, [Historical])),
        ok = ekka_member_state_SUITE:stop_clean(N),
        ok = file:write_file(filename:join(Dir, "ekka_member_snapshot"), <<"broken">>),
        N = ekka_member_state_SUITE:restart_vm(N),
        ?assertMatch({invalid_snapshot, _, _}, ekka_member_admission_SUITE:reject_start(N, no))
    after ekka_ct:stop_slave(N)
    end.

cold_read(Name) ->
    ?assertError(badarg, binary_to_existing_atom(Name)),
    ?S:read().

cold_start(Name) ->
    ?assertError(badarg, binary_to_existing_atom(Name)),
    ekka:start().
