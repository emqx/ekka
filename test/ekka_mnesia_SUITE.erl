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

-module(ekka_mnesia_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-record(kv_tab, {key, val}).

all() -> ekka_ct:all(?MODULE).

init_per_suite(Config) ->
    ok = application:set_env(ekka, cluster_name, ekka),
    ok = application:set_env(ekka, cluster_discovery, {manual, []}),
    application:ensure_all_started(ekka),
    Config.

end_per_suite(_Config) ->
    ok = application:stop(ekka),
    ekka_mnesia:ensure_stopped().

t_membership_guard(_) ->
    Reject = fun(Node, Targets, _) -> {error, {busy, Node, Targets}} end,
    ok = ekka:callback(membership_guard, Reject),
    Local = node(),
    Peer = 'peer@localhost',
    try
        ?assertEqual({error, {guard_refused, {busy, Local, []}}}, ekka_mnesia:start()),
        ?assertEqual({error, {busy, Local, []}}, ekka_mnesia:ensure_started()),
        ?assertEqual({error, {busy, Local, [Peer]}}, ekka_mnesia:join_cluster(Peer)),
        ?assertEqual({error, {busy, Peer, []}}, ekka_cluster:force_leave(Peer)),
        ?assertEqual({error, {guard_refused, {busy, Local, []}}},
                     ekka_cluster:heal(shutdown_and_reboot)),
        ?assert(is_pid(whereis(ekka_sup))),
        ?assertEqual(yes, mnesia:system_info(is_running))
    after
        application:unset_env(ekka, {callback, membership_guard})
    end.

t_data_dir(_) ->
    ekka_mnesia:data_dir().

t_create_del_table(_) ->
    ok = ekka_mnesia:create_table(kv_tab, [
                {ram_copies, [node()]},
                {record_name, kv_tab},
                {attributes, record_info(fields, kv_tab)},
                {storage_properties, []}]),
    ok = ekka_mnesia:copy_table(kv_tab, disc_copies),
    ok = mnesia:dirty_write(#kv_tab{key = a, val = 1}),
    {atomic, ok} = mnesia:del_table_copy(kv_tab, node()).

%% -spec(join_cluster(node()) -> ok).
%% -spec(leave_cluster(node()) -> ok | {error, any()}).
t_join_leave_cluster(_) ->
    N0 = node(),
    N1 = ekka_ct:start_slave(node, n1),
    try
        ok = rpc:call(N1, ekka_mnesia, start, []),
        ok = rpc:call(N1, ekka_mnesia, join_cluster, [N0]),
        #{running_nodes := [N0, N1]} = ekka_mnesia:cluster_info(),
        [N0, N1] = lists:sort(ekka_mnesia:running_nodes()),
        ok = rpc:call(N1, ekka_mnesia, leave_cluster, []),
        #{running_nodes := [N0]} = ekka_mnesia:cluster_info(),
        [N0] = ekka_mnesia:running_nodes(),
        ok = rpc:call(N1, ekka_mnesia, ensure_stopped, [])
    after
        ok = ekka_ct:stop_slave(N1)
    end.

%% -spec(cluster_status(node()) -> running | stopped | false).
t_cluster_status(_) ->
    N0 = node(),
    N1 = ekka_ct:start_slave(node, n1),
    try
        ok = rpc:call(N1, ekka_mnesia, start, []),
        ok = rpc:call(N1, ekka_mnesia, join_cluster, [N0]),
        running = ekka_mnesia:cluster_status(N1),
        ok = rpc:call(N1, ekka_mnesia, leave_cluster, [])
    after
        ok = ekka_ct:stop_slave(N1)
    end.

%% -spec(remove_from_cluster(node()) -> ok | {error, any()}).
t_remove_from_cluster(_) ->
    N0 = node(),
    N1 = ekka_ct:start_slave(node, n1),
    try
        ok = rpc:call(N1, ekka_mnesia, start, []),
        ok = rpc:call(N1, ekka_mnesia, join_cluster, [N0]),
        #{running_nodes := [N0, N1]} = ekka_mnesia:cluster_info(),
        [N0, N1] = lists:sort(ekka_mnesia:running_nodes()),
        [N0, N1] = lists:sort(ekka_mnesia:cluster_nodes(all)),
        [N0, N1] = lists:sort(ekka_mnesia:cluster_nodes(running)),
        [] = ekka_mnesia:cluster_nodes(stopped),
        ok = ekka_mnesia:remove_from_cluster(N1),
        #{running_nodes := [N0]} = ekka_mnesia:cluster_info(),
        [N0] = ekka_mnesia:running_nodes(),
        [N0] = ekka_mnesia:cluster_nodes(all),
        [N0] = ekka_mnesia:cluster_nodes(running),
        ok = rpc:call(N1, ekka_mnesia, ensure_stopped, [])
    after
        ok = ekka_ct:stop_slave(N1)
    end.

t_diagnosis_busy_dets(_) ->
    Node = ekka_ct:start_slave(node, busy_dets),
    try
        ok = rpc:call(Node, ekka_mnesia, start, []),
        ?assertEqual(ok, rpc:call(Node, ?MODULE, check_busy_dets, [], 5000))
    after
        ok = ekka_ct:stop_slave(Node)
    end.

check_busy_dets() ->
    Tab = busy_dets,
    {atomic, ok} = mnesia:create_table(Tab, [{disc_only_copies, [node()]}]),
    mnesia_lib:set({Tab, load_node}, unknown),
    Owner = dets:info(Tab, owner),
    true = erlang:suspend_process(Owner),
    try
        Result = rpc:call(node(), ekka_mnesia, diagnosis_tab, [Tab], 2000),
        ?assertMatch(<<"Table busy_dets is waiting for one of the nodes: []", _/binary>>,
                     iolist_to_binary(Result))
    after
        erlang:resume_process(Owner)
    end,
    {atomic, ok} = mnesia:delete_table(Tab),
    ?assertMatch(<<"Not able to read table info for busy_dets", _/binary>>,
                 iolist_to_binary(ekka_mnesia:diagnosis_tab(Tab))).

t_diagnosis_tab(_)->
    TestTab = test_tab_1,
    N1 = ekka_ct:start_slave(node, n1),
    N2 = ekka_ct:start_slave(node, n2),

    try
        %% Start ekka on two nodes
        ok = rpc:call(N1, ekka_mnesia, start, []),
        ok = rpc:call(N2, ekka_mnesia, start, []),
        ok = rpc:call(N1, ekka_mnesia, join_cluster, [N2]),

        %% Create a test table
        {atomic, ok} = rpc:call(N1, mnesia, create_table, [TestTab, [{disc_copies, [N1,N2]}]]),
        %% Ensure table is ready
        ?assertEqual(ok, rpc:call(N1, mnesia, wait_for_tables, [[TestTab], 1000])),
        timer:sleep(100),
        %% Stop N1
        ok = ekka_ct:stop_slave(N1),
        %% Stop N2
        ok = ekka_ct:stop_slave(N2),
        ?assertEqual({badrpc, nodedown}, rpc:call(N1, mnesia, wait_for_tables, [[TestTab], 1000])),
        ?assertEqual({badrpc, nodedown}, rpc:call(N2, mnesia, wait_for_tables, [[TestTab], 1000])),

        %% Start N1, N1 mnesia doesn't know N2 is down
        N1 = ekka_ct:start_slave(node, n1),
        ok = rpc:call(N1, mnesia, start, []), %%ekka_mnesia:start/0 will block
        ?assertEqual( {timeout,[test_tab_1]}
                    , rpc:call(N1, mnesia, wait_for_tables, [[TestTab], 5000])),
        ?assertEqual(ok, rpc:call(N1, ekka_mnesia, diagnosis, [[TestTab]])),

        %% Start N2 only, but not mnesia
        N2 = ekka_ct:start_slave(node, n2),
        %% Check N1 still waits for the mnesia on N2
        ?assertEqual( {timeout,[test_tab_1]}
                    , rpc:call(N1, mnesia, wait_for_tables, [[TestTab], 5000])),
        ?assertEqual(ok, rpc:call(N1, ekka_mnesia, diagnosis, [[TestTab]])),

        %% Start mnesia on N2.
        ok = rpc:call(N2, ekka_mnesia, start, []),

        %% Start ekka_mnesia on N1, no blocking
        ok = rpc:call(N1, ekka_mnesia, start, []),

        %% Check tables are loaded on two
        ?assertEqual(ok, rpc:call(N1, mnesia, wait_for_tables, [[TestTab], 1000])),
        ?assertEqual(ok, rpc:call(N2, mnesia, wait_for_tables, [[TestTab], 1000])),
        ?assertEqual(ok, rpc:call(N1, ekka_mnesia, diagnosis, [[TestTab]])),
        ?assertEqual(ok, rpc:call(N2, ekka_mnesia, diagnosis, [[TestTab]]))

    after
        ?assertEqual({atomic, ok}, rpc:call(N2, mnesia, delete_table, [TestTab])),

        ok = ekka_ct:stop_slave(N1),
        ok = ekka_ct:stop_slave(N2)
    end,
    ok.

t_delete_schema_after_reader(_) ->
    with_stopped_mnesia(fun(Node, File) ->
        %% Pause the remote query after the file check, before DETS opens it.
        Pause = fun
            (Test, {in, {'$gen_call', _, {open, schema, _}}}, _) ->
                Test ! {opening, self()},
                receive continue -> done after 10000 -> done end;
            (Test, _, _) -> Test
        end,
        ok = rpc:call(Node, sys, install, [dets, {Pause, self()}]),
        Read = rpc:async_call(Node, mnesia, system_info, [running_db_nodes]),
        Dets = receive {opening, Pid} -> Pid after 5000 -> error(no_schema_read) end,
        Delete = try
            contend_for_schema(Node, ekka_mnesia, delete_schema, [])
        after
            Dets ! continue
        end,
        ?assertEqual({value, []}, rpc:nb_yield(Read, 5000)),
        ?assertEqual({value, ok}, rpc:nb_yield(Delete, 5000)),
        ?assertEqual({error, enoent}, file:read_file_info(File))
    end).

t_delete_schema_before_reader(_) ->
    with_stopped_mnesia(fun(Node, File) ->
        {Delete, Server, _} = pause_purge(Node, File),
        Read = try
            contend_for_schema(Node, mnesia, system_info, [running_db_nodes])
        after
            Server ! continue
        end,
        ?assertEqual({value, ok}, rpc:nb_yield(Delete, 5000)),
        ?assertEqual({value, []}, rpc:nb_yield(Read, 5000)),
        ?assertEqual({error, enoent}, file:read_file_info(File))
    end).

t_delete_schema_owner_down(_) ->
    with_stopped_mnesia(fun(Node, File) ->
        {Delete, Server, Deleter} = pause_purge(Node, File),
        try
            exit(Deleter, kill),
            ?assertMatch({value, {badrpc, _}}, rpc:nb_yield(Delete, 5000))
        after
            Server ! continue
        end,
        ?assertEqual([], rpc:call(Node, mnesia, system_info, [running_db_nodes], 5000)),
        ?assert(filelib:is_regular(File))
    end).

%% Pause after OTP has unlocked its own schema read, before it unlinks the file.
pause_purge(Node, File) ->
    Dir = filename:dirname(File),
    Pause = fun
        (Test, {in, {'$gen_call', {Pid, _}, {list_dir, Path}}}, _) when Path =:= Dir ->
            Test ! {purging, self(), Pid},
            receive continue -> done after 10000 -> done end;
        (Test, _, _) -> Test
    end,
    ok = rpc:call(Node, sys, install, [file_server_2, {Pause, self()}]),
    Delete = rpc:async_call(Node, ekka_mnesia, delete_schema, []),
    receive
        {purging, Server, Deleter} -> {Delete, Server, Deleter}
    after 5000 -> error(no_purge)
    end.

%% Observe contention directly instead of assuming the second RPC has started.
contend_for_schema(Node, Mod, Fun, Args) ->
    Watch = fun
        (Test, {in, {'$gen_call', _, {set_lock, {{mnesia_table_lock, schema}, _}}}}, _) ->
            {watching, Test};
        ({watching, Test}, {out, Granted, _, _}, _) ->
            Test ! {schema_lock_attempt, Granted}, done;
        (Test, _, _) -> Test
    end,
    ok = rpc:call(Node, sys, install, [global_name_server, {watch_schema, Watch, self()}]),
    Pending = rpc:async_call(Node, Mod, Fun, Args),
    receive
        {schema_lock_attempt, Granted} -> ?assertEqual(false, Granted)
    after 5000 -> error(no_schema_lock_attempt)
    end,
    Pending.

t_delete_schema_failure(_) ->
    with_stopped_mnesia(fun(Node, File) ->
        ?assertEqual(ok, rpc:call(Node, ?MODULE, check_delete_failure, [])),
        ?assert(filelib:is_regular(File))
    end).

check_delete_failure() ->
    ok = meck:new(mnesia_schema, [unstick, passthrough]),
    Probe = fun() ->
        global:trans({{mnesia_table_lock, schema}, make_ref()}, fun() -> free end, [node()], 0)
    end,
    ok = meck:expect(mnesia_schema, delete_schema2, fun() -> {error, denied} end),
    ?assertEqual({error, denied}, ekka_mnesia:delete_schema()),
    ?assertEqual(free, Probe()),
    ok = meck:expect(mnesia_schema, delete_schema2, fun() ->
        ?assertEqual(aborted, Probe()),
        meck:exception(error, delete_failed)
    end),
    ?assertError(delete_failed, ekka_mnesia:delete_schema()),
    %% The caller must still be alive, otherwise global releases its locks.
    ?assertEqual(free, Probe()).

with_stopped_mnesia(Test) ->
    Node = ekka_ct:start_slave(node, schema_delete),
    try
        ok = rpc:call(Node, ekka_mnesia, start, []),
        ok = rpc:call(Node, ekka_mnesia, ensure_stopped, []),
        File = rpc:call(Node, mnesia_lib, tab2dat, [schema]),
        ?assert(filelib:is_regular(File)),
        Test(Node, File)
    after
        ok = ekka_ct:stop_slave(Node)
    end.

reject_cleanup(Phase, Root) ->
    {error, {rejected, Phase, Root}}.

broken_cleanup(preflight, _) -> error(unavailable);
broken_cleanup(before_delete, _) -> ok.

cleanup(before_delete, Root) ->
    true = filelib:is_regular(filename:join(Root, "schema.DAT")),
    undefined = whereis(mnesia_monitor),
    {ok, "app_data"};
cleanup(after_delete, Root) ->
    false = filelib:is_regular(filename:join(Root, "schema.DAT")),
    Dir = filename:join(Root, "app_data"),
    ok = file:delete(filename:join(Dir, "marker")),
    file:del_dir(Dir).

t_cleanup_preflight(_) ->
    N = ekka_ct:start_slave(node, cleanup_preflight),
    try
        ok = erpc:call(N, ekka_mnesia, start, []),
        Root = erpc:call(N, ekka_mnesia, data_dir, []),
        ?assert(erpc:call(N, ekka_mnesia, initial_schema, [])),
        ok = erpc:call(N, ekka, callback, [schema_cleanup, fun ?MODULE:reject_cleanup/2]),
        Error = {error, {rejected, preflight, Root}},
        Monitor = erpc:call(N, erlang, whereis, [mnesia_monitor]),
        ?assert(is_pid(Monitor)),
        ?assertEqual(Error, erpc:call(N, ekka_mnesia, join_cluster, [node()])),
        ?assertEqual(Error, erpc:call(N, ekka_cluster, prepare, [leave])),
        ?assertEqual(Monitor, erpc:call(N, erlang, whereis, [mnesia_monitor])),
        ?assertEqual(missing, erpc:call(N, ekka_member_snapshot, read, [])),
        ok = erpc:call(N, ekka_mnesia, ensure_stopped, []),
        ?assertEqual({error, {rejected, before_delete, Root}},
                     erpc:call(N, ekka_mnesia, delete_schema, [])),
        ok = erpc:call(N, ekka, callback, [schema_cleanup, fun ?MODULE:broken_cleanup/2]),
        ?assertEqual({error, {schema_cleanup_failed, preflight, error, unavailable}},
                     erpc:call(N, ekka_member_snapshot, before_delete, [])),
        ?assertEqual({error, {invalid_cleanup_result, before_delete, ok}},
                     erpc:call(N, ekka_mnesia, delete_schema, [])),
        ?assert(filelib:is_regular(filename:join(Root, "schema.DAT")))
    after
        ok = ekka_ct:stop_slave(N)
    end.

app_marker(N, File) ->
    ok = erpc:call(N, ekka, callback, [schema_cleanup, fun ?MODULE:cleanup/2]),
    Marker = filename:join([filename:dirname(File), "app_data", "marker"]),
    ok = filelib:ensure_dir(Marker),
    ok = file:write_file(Marker, <<"keep">>),
    Marker.

t_delete_schema_cleanup(_) ->
    with_stopped_mnesia(fun(N, File) ->
        Marker = app_marker(N, File),
        ?assertEqual(ok, erpc:call(N, ekka_mnesia, delete_schema, [])),
        ?assertNot(filelib:is_dir(filename:dirname(Marker))),
        ?assertEqual(fresh, erpc:call(N, ekka_member_snapshot, inspect, []))
    end).

t_delete_schema_residue(_) ->
    with_stopped_mnesia(fun(N, File) ->
        Marker = app_marker(N, File),
        ok = erpc:call(N, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
        ok = erpc:call(N, meck, expect, [mnesia_schema, delete_schema2, fun() -> ok end]),
        ?assertMatch({error, {incomplete_delete, _, _}}, erpc:call(N, ekka_mnesia, delete_schema, [])),
        ?assert(filelib:is_regular(File)),
        ?assertEqual({ok, <<"keep">>}, file:read_file(Marker)),
        ok = file:delete(Marker),
        ok = file:del_dir(filename:dirname(Marker)),
        ok = erpc:call(N, meck, unload, [mnesia_schema]),
        Extra = filename:join(filename:dirname(File), "unexpected"),
        ok = file:write_file(Extra, <<"data">>),
        ?assertMatch({error, {incomplete_delete, _, ["unexpected"]}},
                     erpc:call(N, ekka_mnesia, delete_schema, [])),
        ?assertEqual({ok, <<"data">>}, file:read_file(Extra)),
        ?assertMatch({error, {incomplete_database, _}}, erpc:call(N, ekka_member_snapshot, inspect, []))
    end).

t_database_before_first_start(_) ->
    N = ekka_ct:start_slave(node, first_start),
    try
        ?assertEqual(fresh, erpc:call(N, ekka_member_snapshot, inspect, [])),
        Dir = erpc:call(N, ekka_mnesia, data_dir, []),
        ok = filelib:ensure_dir(Dir),
        ok = erpc:call(N, mnesia, create_schema, [[N]]),
        ?assertEqual({ok, ["FALLBACK.BUP"]}, file:list_dir(Dir)),
        ?assertEqual(legacy, erpc:call(N, ekka_member_snapshot, inspect, []))
    after ekka_ct:stop_slave(N)
    end.
