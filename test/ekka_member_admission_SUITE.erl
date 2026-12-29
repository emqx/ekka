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

init_per_testcase(Case, Config) when Case =:= t_replaced_sender_precheck;
                                   Case =:= t_removed_replacement_precheck ->
    [{nodes, [start(admission_a), start(admission_b), start(admission_c)]} | Config];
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

t_replaced_sender_precheck(Config) -> replaced_sender_precheck(Config, {active, 3}).
t_removed_replacement_precheck(Config) -> replaced_sender_precheck(Config, {removed, 4}).

replaced_sender_precheck(Config, Decision) ->
    [A, B, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    [ok = erpc:call(N, ekka, join, [A]) || N <- [B, C]],
    [begin
        true = erpc:call(N, erlang, set_cookie, [Peer, disconnected]),
        true = erpc:call(N, erlang, disconnect_node, [Peer])
     end || {N, Peer} <- [{B, A}, {B, C}, {C, A}]],
    [?HELPER:await(fun() -> erpc:call(N, mnesia, system_info, [running_db_nodes]) =:= [N] end)
     || N <- [A, B, C]],
    ok = erpc:call(A, ekka, force_leave, [C]),
    ok = erpc:call(C, ekka, force_leave, [B]),
    ok = erpc:call(C, ekka, force_leave, [A]),
    Dir = dir(C),
    DirB = dir(B),
    ok = ?HELPER:stop_clean(C),
    ?assertMatch(#{members := #{B := {removed, 2}, C := {active, 1}}}, saved(Dir)),
    ok = file:rename(Dir, Dir ++ ".old"),
    C = start(admission_c),
    ok = erpc:call(C, ekka, join, [A]),
    %% B missed the replacement and would still accept a notice from the old C.
    ?assertEqual({Id, 1, {active, 3}}, erpc:call(A, ?GATE, identity, [C])),
    ?assertEqual({Id, 1, {active, 1}}, erpc:call(B, ?GATE, identity, [C])),
    ok = ?HELPER:stop_clean(C),
    case Decision of
        {active, 3} -> ok;
        {removed, 4} -> ok = erpc:call(A, ekka, force_leave, [C])
    end,
    ?assertEqual({Id, 1, Decision}, erpc:call(A, ?GATE, identity, [C])),
    ok = file:rename(Dir, Dir ++ ".new"),
    ok = file:rename(Dir ++ ".old", Dir),
    true = erpc:call(B, erlang, set_cookie, [C, erlang:get_cookie()]),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A,B]}]}]),
    ?assertEqual({expired, Id, 1, Decision}, reject_start(C, no)),
    ?assertMatch(#{members := #{C := Decision}}, saved(Dir)),
    ?assertMatch(#{members := #{B := {active, 1}}}, saved(DirB)),
    ?assertEqual(ok, erpc:call(B, ?GATE, status, [])),
    ?assertEqual({Id, 1, {active, 1}}, erpc:call(B, ?GATE, identity, [B])).

t_precheck_notifies_removed_peer(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    ok = erpc:call(C, ekka, join, [A]),
    true = erpc:call(C, erlang, set_cookie, [A, disconnected]),
    true = erpc:call(C, erlang, disconnect_node, [A]),
    ?HELPER:await(fun() -> erpc:call(C, mnesia, system_info, [running_db_nodes]) =:= [C] end),
    ok = erpc:call(C, ekka, force_leave, [A]),
    DirA = dir(A),
    ok = ?HELPER:stop_clean(C),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A]}]}]),
    true = monitor_node(A, true),
    ok = erpc:call(C, ?GATE, precheck, []),
    down(A),
    ?assertMatch(#{members := #{A := {removed, 2}}}, saved(DirA)),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ok = erpc:call(C, ekka, start, []),
    ?assertEqual(ok, erpc:call(C, ?GATE, status, [])),
    ?assertEqual({Id, 1, {active, 1}}, erpc:call(C, ?GATE, current, [C])),
    ?assertEqual([C], erpc:call(C, mnesia, system_info, [db_nodes])).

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
    deny_read(C, Path),
    ?assertEqual({read_snapshot, Path, eacces}, reject_start(C, no)),
    ?assertEqual({ok, Original}, file:read_file(Path)),
    ?assert(filelib:is_file(filename:join(Dir, "schema.DAT"))).

deny_read(C, Path) ->
    ok = erpc:call(C, meck, new, [file, [unstick, passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [file, read_file, fun
        (File) when File =:= Path -> {error, eacces};
        (File) -> meck:passthrough([File])
    end]).

t_expiry_during_shutdown(Config) ->
    [_, C] = proplists:get_value(nodes, Config),
    Test = self(),
    Dir = dir(C),
    ok = erpc:call(C, ekka, callback, [invalidated, fun() ->
        Test ! {stopping, self()},
        receive stop -> ok after 30000 -> error(stop_timeout) end
    end]),
    ?HELPER:join_hook(C, ?SNAP, observe, fun(Id, Updates) ->
        case maps:get(node(), Updates, undefined) of
            {removed, 2} ->
                Test ! {saving, self()},
                receive save -> ok after 20000 -> error(save_timeout) end;
            _ -> ok
        end,
        meck:passthrough([Id, Updates])
    end),
    true = monitor_node(C, true),
    ok = erpc:call(C, mnesia, dirty_write, [{?STATE, C, removed, 2, undefined, #{}}]),
    Writer = receive {saving, W} -> W after 5000 -> error(no_write) end,
    Stopper = receive {stopping, S} -> S after 5000 -> error(no_stopper) end,
    Stop = erpc:send_request(C, ekka, stop, []),
    %% The writer must survive the supervisor's five-second shutdown timeout.
    ?assertEqual(no_response, erpc:wait_response(Stop, 6000)),
    ?assert(erpc:call(C, erlang, is_process_alive, [Writer])),
    Writer ! save,
    ?assertEqual({response, ok}, erpc:wait_response(Stop, 10000)),
    ?assertMatch(#{members := #{C := {removed, 2}}}, saved(Dir)),
    ?assert(erpc:call(C, erlang, is_process_alive, [Stopper])),
    Stopper ! stop,
    down(C).

t_expired_during_read_failure(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    expired_during_read_failure(A, removed, 2, event),
    expired_during_read_failure(C, active, 3, periodic).

expired_during_read_failure(N, State, Generation, Mode) ->
    Id = ?HELPER:cookie(N),
    Path = file(dir(N)),
    {ok, Original} = file:read_file(Path),
    watch_start(N),
    deny_read(N, Path),
    ?assertEqual({error, {read_snapshot, Path, eacces}}, erpc:call(N, ?STATE, sync, [periodic])),
    ?assertEqual(ok, erpc:call(N, ?GATE, status, [])),
    true = monitor_node(N, true),
    Row = {?STATE, N, State, Generation, undefined, #{}},
    case Mode of
        event -> ok = erpc:call(N, mnesia, dirty_write, [Row]);
        periodic ->
            %% A table reload need not deliver a row event.
            true = erpc:call(N, ets, insert, [?STATE, Row]),
            gen_server:cast({?STATE, N}, reconcile)
    end,
    receive
        {stopped_mnesia, N, yes, no, {error, {member_rejected, {expired, Id, 1, {State, Generation}}}}} ->
            down(N)
    after 5000 -> error({not_rejected, Mode})
    end,
    ?assertEqual({ok, Original}, file:read_file(Path)).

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
    ?HELPER:join_hook(A, ?GATE, identity, fun(N) ->
        Test ! {thrown, N},
        meck:exception(throw, {Id, 1, {removed, 2}})
    end),
    ok = erpc:call(C, ?GATE, precheck, []),
    receive {thrown, C} -> ok after 0 -> error(no_probe) end,
    ok = erpc:call(A, meck, expect, [?GATE, identity, fun(N) ->
        Test ! {probed, N},
        receive timeout_reply -> {Id, 1, {removed, 2}} after 8000 -> unknown end
    end]),
    ok = erpc:call(C, ekka, start, [], 6000),
    receive {probed, C} -> ok after 0 -> error(no_probe) end,
    ?assertEqual([C], erpc:call(C, mnesia, system_info, [db_nodes])),
    ?assertMatch(#{cluster_id := Id, local_generation := 1, members := #{C := {active, 1}}}, saved(Dir)).

t_stale_schema_peer(Config) -> excluded_schema_peer(Config, {active, 3}).
t_mutual_schema_peer(Config) -> excluded_schema_peer(Config, {removed, 2}).

excluded_schema_peer(Config, Decision) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    ok = erpc:call(C, ekka, join, [A]),
    ok = erpc:call(C, ekka, stop, []),
    Dir = dir(A),
    ok = ?HELPER:stop_clean(A),
    A = ?HELPER:restart_vm(A),
    ok = erpc:call(A, ?SNAP, observe, [Id, #{C => Decision}]),
    Original = saved(Dir),
    Test = self(),
    ?HELPER:join_hook(C, ?GATE, identity, fun(N) ->
        Test ! {schema_probe, N},
        {Id, 1, {removed, 2}}
    end),
    Worker = spawn(A, fun() -> Test ! {precheck_done, ?GATE:precheck()} end),
    try
        [receive {schema_probe, A} -> ok after 3000 -> error(no_schema_probe) end
         || _ <- [first, retry]],
        receive {precheck_done, Result} -> error({excluded_peer_admitted, Result})
        after 0 -> ok end,
        ?assert(erpc:call(A, erlang, is_process_alive, [Worker])),
        ?assertEqual(no, erpc:call(A, mnesia, system_info, [is_running])),
        ?assertEqual(ok, erpc:call(A, ?GATE, status, [])),
        ?assertEqual(Original, saved(Dir))
    after
        exit(Worker, kill)
    end.

t_mutual_start(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    ok = erpc:call(C, ekka, join, [A]),
    true = erpc:call(C, erlang, set_cookie, [A, disconnected]),
    true = erpc:call(C, erlang, disconnect_node, [A]),
    [begin
        ?HELPER:await(fun() -> erpc:call(N, mnesia, system_info, [running_db_nodes]) =:= [N] end),
        ok = erpc:call(N, ekka, force_leave, [Other])
     end || {N, Other} <- [{A, C}, {C, A}]],
    Dir = dir(C),
    ok = ?HELPER:stop_clean(C),
    C = ?HELPER:restart_vm(C),
    ok = erpc:call(C, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A]}]}]),
    Test = self(),
    ok = erpc:call(C, ekka, callback, [mutual_removal, fun(Details) ->
        Test ! {alert, Details, mnesia:system_info(is_running)}
    end]),
    ok = erpc:call(C, ekka, start, []),
    receive {alert, #{node := C, peer := A, local_removal := 2, peer_removal := 2}, no} -> ok
    after 2000 -> error(no_startup_warning) end,
    [begin
        ?assertEqual([N], erpc:call(N, mnesia, system_info, [db_nodes])),
        ?assertEqual(ok, erpc:call(N, ?GATE, status, [])),
        ?assertEqual({Id, 1, {removed, 2}}, erpc:call(N, ?GATE, identity, [Peer])),
        ?assertEqual(ok, erpc:call(N, ?STATE, sync, [periodic]))
     end || {N, Peer} <- [{A,C}, {C,A}]],
    ?assertMatch(#{members := #{C := {active, 1}, A := {removed, 2}}}, saved(Dir)).

t_mutual_restart_and_join(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    t_mutual_start(Config),
    [ok = ?HELPER:stop_clean(N) || N <- [A,C]],
    [begin
        N = ?HELPER:restart_vm(N),
        ok = erpc:call(N, application, set_env, [ekka, cluster_discovery, {static, [{seeds, [A,C]}]}]),
        ok = erpc:call(N, ekka, start, [])
     end || N <- [A,C]],
    [begin
        ?assertEqual({error, {explicit_join_required, N}},
                     erpc:call(N, ekka_cluster, join, [Peer, auto])),
        ?assertEqual(ok, erpc:call(N, ?GATE, status, [])),
        ?assertEqual([N], erpc:call(N, mnesia, system_info, [db_nodes])),
        ?assertEqual([N], erpc:call(N, mnesia, system_info, [running_db_nodes])),
        [?assertEqual([N], erpc:call(N, mnesia, table_info, [Tab, all_nodes]))
         || Tab <- erpc:call(N, mnesia, system_info, [tables])]
     end || {N, Peer} <- [{A,C}, {C,A}]],
    Id = ?HELPER:cookie(A),
    Old = erpc:call(C, ?GATE, identity, [A]),
    ?assertEqual({Id, 1, {removed, 2}}, Old),
    ok = erpc:call(C, ekka, join, [A]),
    ?assertEqual({required, 3}, erpc:call(C, ?STATE, cleanup, [C])),
    Members = #{A => {active, 1}, C => {active, 3}},
    [?HELPER:await_inventory(N, Id, Members, [C]) || N <- [A,C]],
    ?assertMatch(#{local_generation := 3, joining := false, members := Members}, saved(dir(C))),
    ?assertEqual(expired, erpc:call(A, ?GATE, check_notice, [C, 1, Old])),
    ?assertEqual(ok, erpc:call(A, ?GATE, status, [])).

t_join_requires_matching_removals(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    Path = file(dir(A)),
    {ok, Original} = file:read_file(Path),
    t_mutual_start(Config),
    [?HELPER:hold_expiry(N) || N <- [A,C]],
    %% A can report removing C even when its own grant is no longer valid.
    ok = erpc:call(A, ?SNAP, observe, [Id, #{A => {active, 3}}]),
    ?assertEqual({ok, Id, {removed, 2}}, erpc:call(A, ?STATE, join_target, [C, manual])),
    ?assertEqual(unknown, erpc:call(A, ?GATE, identity, [C])),
    reject_join(C, A),
    reject_join(A, C),
    %% A restored from before C joined has the same cluster ID but no reverse removal.
    ok = erpc:call(A, mnesia, dirty_delete, [?STATE, C]),
    ok = file:write_file(Path, Original),
    {ok, _} = erpc:call(A, ?SNAP, load, []),
    ?assertEqual({Id, 1, undefined}, erpc:call(A, ?GATE, identity, [C])),
    reject_join(A, C),
    reject_join(C, A),
    %% A later removed a replacement for C. The old C cannot authorize either join.
    Row = {?STATE, C, removed, 4, {make_ref(), removed}, #{}},
    ok = erpc:call(A, mnesia, dirty_write, [Row]),
    ok = erpc:call(A, ?SNAP, observe, [Id, #{C => {removed, 4}}]),
    reject_join(A, C),
    reject_join(C, A).

reject_join(N, Peer) ->
    Dir = dir(N),
    Before = saved(Dir),
    Monitor = erpc:call(N, erlang, whereis, [mnesia_monitor]),
    ?assert(is_pid(Monitor)),
    ?assertEqual({error, unclean_join_source}, erpc:call(N, ekka, join, [Peer])),
    ?assertEqual(Monitor, erpc:call(N, erlang, whereis, [mnesia_monitor])),
    ?assertEqual(Before, saved(Dir)).

t_stale_sender(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Id = ?HELPER:cookie(A),
    ok = erpc:call(A, ?SNAP, observe, [Id, #{C => {active, 3}}]),
    ok = erpc:call(A, ?STATE, sync, [periodic]),
    Old = {Id, 1, {removed, 2}},
    ?assertEqual(expired, erpc:call(A, ?GATE, check_peer, [C, Old])),
    ?assertEqual(valid, erpc:call(A, ?GATE, check_peer, [C, {Id, 3, {active, 1}}])),
    ?assertEqual(unknown, erpc:call(A, ?GATE, check_peer, [C, unknown])),
    ?assertEqual(foreign, erpc:call(A, ?GATE, check_peer, [C, {other, 1, {removed, 2}}])),
    Monitor = {ekka_node_monitor, A},
    [gen_server:cast(Monitor, Msg) || Msg <- [
        {heartbeat, C, Old},
        {member_expired, C, 1, Old},
        {member_expired, C, 3, {Id, 3, {removed, 4}}},
        {member_expired, Id, 1, {removed, 2}}]],
    ?assertEqual([], gen_server:call(Monitor, partitions)),
    ?assertEqual(ok, erpc:call(A, ?GATE, status, [])),
    ?assertMatch(#{members := #{A := {active, 1}, C := {active, 3}}}, saved(dir(A))),
    %% A newer, valid sender can still remove us.
    watch_start(A),
    true = monitor_node(A, true),
    gen_server:cast(Monitor, {member_expired, C, 1, {Id, 3, {removed, 2}}}),
    receive
        {stopped_mnesia, A, yes, no, {error, {member_rejected, {expired, Id, 1, {removed, 2}}}}} ->
            down(A)
    after 5000 -> error(no_expiry) end.

t_removed_replacement_runtime(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    t_mutual_start(Config),
    Id = ?HELPER:cookie(A),
    Dir = dir(C),
    Old = erpc:call(C, ?GATE, identity, [A]),
    ?assertEqual({Id, 1, {removed, 2}}, Old),
    true = monitor_node(C, true),
    ok = erpc:call(A, ?SNAP, observe, [Id, #{C => {removed, 4}}]),
    %% Only C's replacement can have removed A in the same round.
    ?assertEqual(mutual, erpc:call(A, ?GATE, check_notice, [C, 1, {Id, 3, {removed, 2}}])),
    ?assertEqual(expired, erpc:call(A, ?GATE, check_notice, [C, 1, Old])),
    Monitor = {ekka_node_monitor, A},
    gen_server:cast(Monitor, {member_expired, C, 1, Old}),
    gen_server:cast(Monitor, {heartbeat, C, Old}),
    down(C),
    ?assertMatch(#{members := #{C := {removed, 4}}}, saved(Dir)),
    ?assertEqual(ok, erpc:call(A, ?GATE, status, [])),
    ?assertEqual({Id, 1, {active, 1}}, erpc:call(A, ?GATE, identity, [A])).

t_remote_replica(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Before = saved(dir(C)),
    ok = erpc:call(A, mnesia, dirty_write, [{?STATE, C, removed, 2, undefined, #{}}]),
    Key = {?STATE, where_to_read},
    try
        erpc:call(C, mnesia_lib, set, [Key, A]),
        ?assertMatch([{?STATE, C, removed, 2, _, _}], erpc:call(C, mnesia, dirty_read, [?STATE, C])),
        [?assertEqual({error, local_member_replica}, erpc:call(C, ?STATE, sync, [Mode]))
         || Mode <- [{event, C}, periodic, startup]],
        ?assertEqual(ok, erpc:call(C, ?GATE, status, [])),
        ?assertEqual(Before, saved(dir(C)))
    after erpc:call(C, mnesia_lib, set, [Key, C]) end,
    ?assertEqual(ok, erpc:call(C, ?STATE, sync, [periodic])).
