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

-module(ekka_membership_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include("ekka.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> ekka_ct:all(?MODULE).

init_per_testcase(_TestCase, Config) ->
    ok = meck:new(ekka_mnesia, [non_strict, passthrough, no_history]),
    ok = meck:expect(ekka_mnesia, cluster_status, fun(_) -> running end),
    {ok, _} = ekka_membership:start_link(),
    ok = init_membership(3),
    Config.

end_per_testcase(_TestCase, Config) ->
    ok = ekka_membership:stop(),
    ok = meck:unload(ekka_mnesia),
    Config.

t_membership_table_read_concurrency(_) ->
    Tid = ets:whereis(membership),
    ?assertEqual(Tid, persistent_term:get({ekka_membership, table})),
    ?assertEqual(true, ets:info(Tid, read_concurrency)),
    ok = ekka_membership:upgrade_membership_table(),
    ?assertEqual(Tid, persistent_term:get({ekka_membership, table})).

t_upgrade_membership_table(_) ->
    Peer = 'n1@127.0.0.1',
    Original = ekka_membership:members(),
    Owner = whereis(ekka_membership),
    State = sys:replace_state(Owner, fun(S) ->
        true = ets:delete(membership),
        membership = ets:new(membership, [named_table, ordered_set, protected, {keypos, #member.node}]),
        true = ets:insert(membership, Original),
        true = persistent_term:erase({ekka_membership, table}),
        S
    end),
    Old = ets:whereis(membership),
    ?assertEqual(Original, ekka_membership:members()),
    ok = ekka_membership:upgrade_membership_table(),
    New = persistent_term:get({ekka_membership, table}),
    ?assertNotEqual(Old, New),
    ?assertEqual(true, ets:info(New, read_concurrency)),
    ?assertEqual(Owner, ets:info(New, owner)),
    ?assertEqual(State, sys:get_state(Owner)),
    ?assertEqual(Original, ekka_membership:members()),
    ok = ekka_membership:node_down(Peer),
    ok = ekka_membership:upgrade_membership_table(),
    ?assertEqual(New, persistent_term:get({ekka_membership, table})),
    ?assertMatch(#member{status = down}, ekka_membership:lookup_member(Peer)),
    ?assertMatch([#member{status = up}], ets:lookup(Old, Peer)),
    gen_server:cast(Owner, {leaving, Peer}),
    _ = sys:get_state(Owner),
    ?assertNot(ekka_membership:is_member(Peer)),
    ?assertEqual(Original, ets:tab2list(Old)),

    unlink(Owner),
    Ref = monitor(process, Owner),
    exit(Owner, kill),
    receive {'DOWN', Ref, process, Owner, killed} -> ok end,
    {ok, _} = ekka_membership:start_link(),
    ?assertEqual(undefined, ets:info(Old)),
    ?assertEqual(undefined, ets:info(New)),
    ?assertEqual(ets:whereis(membership), persistent_term:get({ekka_membership, table})),
    ?assertMatch(#member{status = up}, ekka_membership:local_member()),
    ?assertNot(ekka_membership:is_member(Peer)).

t_lookup_member(_) ->
    false = ekka_membership:lookup_member('node@127.0.0.1'),
    #member{node = 'n1@127.0.0.1', status = up}
        = ekka_membership:lookup_member('n1@127.0.0.1').

t_coordinator(_) ->
    ?assertEqual(node(), ekka_membership:coordinator()),
    Nodes = ['n1@127.0.0.1', 'n2@127.0.0.1', 'n3@127.0.0.1'],
    ?assertEqual('n1@127.0.0.1', ekka_membership:coordinator(Nodes)).

t_node_down_up(_) ->
    ok = meck:expect(ekka_mnesia, is_node_in_cluster, fun(_) -> true end),
    ok = ekka_membership:node_down('n2@127.0.0.1'),
    ok = timer:sleep(100),
    #member{status = down} = ekka_membership:lookup_member('n2@127.0.0.1'),
    ok = ekka_membership:node_up('n2@127.0.0.1'),
    ok = timer:sleep(100),
    #member{status = up} = ekka_membership:lookup_member('n2@127.0.0.1').

t_mnesia_down_up(_) ->
    ok = ekka_membership:mnesia_down('n2@127.0.0.1'),
    ok = timer:sleep(100),
    #member{mnesia = stopped} = ekka_membership:lookup_member('n2@127.0.0.1'),
    ok = ekka_membership:mnesia_up('n2@127.0.0.1'),
    ok = timer:sleep(100),
    #member{status = up, mnesia = running} = ekka_membership:lookup_member('n2@127.0.0.1').

t_partition_occurred(_) ->
    ok = ekka_membership:partition_occurred('n2@127.0.0.1').

t_partition_healed(_) ->
    ok = ekka_membership:partition_healed(['n2@127.0.0.1']).

t_replace_stale_fun_monitor(_) ->
    Module = ekka_membership_monitor_fixture,
    Dir = filename:join(os:getenv("TMPDIR", "/tmp"),
                        "ekka-membership-" ++ integer_to_list(erlang:unique_integer([positive]))),
    File = filename:join(Dir, atom_to_list(Module) ++ ".beam"),
    Peer = 'n2@127.0.0.1',
    ok = file:make_dir(Dir),
    true = code:add_patha(Dir),
    ok = file:write_file(File, fixture_beam(Module, old)),
    try
        {module, Module} = code:load_binary(Module, File, fixture_beam(Module, old)),
        OldFun = Module:local_fun(),
        ok = ekka:monitor(partition, OldFun),
        ok = ekka:monitor(partition),
        ok = file:write_file(File, fixture_beam(Module, new)),
        {module, Module} = code:load_binary(Module, File, fixture_beam(Module, new)),
        _ = code:purge(Module),
        ?assertEqual(true, is_badfun(OldFun, {partition, {occurred, Peer}})),
        register(ekka_membership_callback_sink, self()),
        ok = ekka:replace_monitor(partition, fun ?MODULE:partition_callback/1),
        Owner = whereis(ekka_membership),
        OwnerRef = monitor(process, Owner),
        ok = ekka_membership:partition_occurred(Peer),
        receive
            {partition_event, {partition, {occurred, Peer}}} -> ok
        after 1000 ->
            ct:fail(missing_partition_callback)
        end,
        receive
            {partition, {occurred, Peer}} -> ok
        after 1000 ->
            ct:fail(missing_partition_process_monitor)
        end,
        receive
            {'DOWN', OwnerRef, process, Owner, Reason} -> ct:fail({membership_crashed, Reason})
        after 0 ->
            ok
        end,
        demonitor(OwnerRef, [flush]),
        ok = ekka:unmonitor(partition)
    after
        catch unregister(ekka_membership_callback_sink),
        code:purge(Module),
        code:delete(Module),
        code:purge(Module),
        code:del_path(Dir),
        _ = file:delete(File),
        _ = file:del_dir(Dir)
    end.

partition_callback(Event) ->
    case whereis(ekka_membership_callback_sink) of
        undefined -> ok;
        Pid -> Pid ! {partition_event, Event}
    end.

is_badfun(Fun, Arg) ->
    case catch Fun(Arg) of
        {'EXIT', {{badfun, _}, _}} -> true;
        _ -> false
    end.

fixture_beam(Module, Version) ->
    Forms = [ {attribute, 1, module, Module}
            , {attribute, 1, export, [{local_fun, 0}, {callback, 1}, {version, 0}]}
            , parse_form("local_fun() -> fun callback/1.")
            , parse_form("callback(Event) -> Event.")
            , parse_form("version() -> " ++ atom_to_list(Version) ++ ".")
            ],
    {ok, Module, Beam} = compile:forms(Forms, [binary]),
    Beam.

parse_form(Source) ->
    {ok, Tokens, _} = erl_scan:string(Source),
    {ok, Form} = erl_parse:parse_form(Tokens),
    Form.

t_announce(_) ->
    ok = ekka_membership:announce(leave).

t_leader(_) ->
    ?assertEqual(node(), ekka_membership:leader()).

t_leader_ignores_incomplete_member(_) ->
    Incomplete = #member{node = 'n0@127.0.0.1',
                         guid = undefined,
                         hash = undefined,
                         status = up,
                         mnesia = running},
    ok = ekka_membership:pong(node(), Incomplete),
    ok = timer:sleep(100),
    ?assertEqual(node(), ekka_membership:leader()),
    ?assertEqual(undefined, ekka_membership:coordinator(['n0@127.0.0.1'])).

t_node_up_preserves_lock_ring(_) ->
    ok = meck:expect(ekka_mnesia, is_node_in_cluster, fun(_) -> true end),
    ok = ekka_membership:node_up('n9@127.0.0.1'),
    ok = timer:sleep(200),
    ?assert(lists:keymember('n9@127.0.0.1', #member.node, ekka_membership:ring(up))),
    ?assertEqual(undefined, ekka_membership:coordinator(['n9@127.0.0.1'])).

t_joiners_reach_quorum_cap(_) ->
    Up = ekka_membership:ring(up),
    ?assertEqual(4, length(Up)),
    Join = fun(Node) ->
        ekka_membership:pong(node(), #member{node = Node, status = joining})
    end,
    Join('n4@127.0.0.1'),
    Join('n5@127.0.0.1'),
    ?assertEqual(Up, gen_server:call(ekka_membership, up_ring)),
    ?assertEqual(Up, ekka_membership:ring(up)),
    Join('n6@127.0.0.1'),
    ?assertEqual([], gen_server:call(ekka_membership, up_ring)),
    ?assertEqual([], ekka_membership:ring(up)),
    ?assertEqual(4, length(ekka_membership:members(up))).

t_is_converged(_) ->
    Incomplete = #member{node = 'n0@127.0.0.1',
                         guid = undefined,
                         hash = undefined,
                         status = up,
                         mnesia = running},
    ok = ekka_membership:pong(node(), Incomplete),
    ok = timer:sleep(100),
    ok = meck:expect(ekka_mnesia, cluster_nodes,
                     fun(all) -> [node(), 'n0@127.0.0.1'] end),
    ?assertNot(ekka_membership:is_converged()),
    ok = meck:expect(ekka_mnesia, cluster_nodes,
                     fun(all) -> [node(), 'n9@127.0.0.1'] end),
    ?assertNot(ekka_membership:is_converged()),
    ok = meck:expect(ekka_mnesia, cluster_nodes, fun(all) -> [node()] end),
    ?assert(ekka_membership:is_converged()).

t_is_all_alive(_) ->
    ?assert(ekka_membership:is_all_alive()).

t_members(_) ->
    ?assertEqual(4, length(ekka_membership:members())).

t_nodelist(_) ->
    Nodes = lists:sort([node(),
                        'n1@127.0.0.1',
                        'n2@127.0.0.1',
                        'n3@127.0.0.1'
                       ]),
    ?assertEqual(Nodes, lists:sort(ekka_membership:nodelist())).

t_is_member(_) ->
    ?assert(ekka_membership:is_member('n1@127.0.0.1')),
    ?assert(ekka_membership:is_member('n2@127.0.0.1')),
    ?assert(ekka_membership:is_member('n3@127.0.0.1')).

t_local_member(_) ->
    #member{node = Node} = ekka_membership:local_member(),
    ?assertEqual(node(), Node).

%%--------------------------------------------------------------------
%% Helper functions
%%--------------------------------------------------------------------

init_membership(N) ->
    lists:foreach(
      fun(Member) ->
              ok = ekka_membership:pong(node(), Member)
      end, lists:map(fun member/1, lists:seq(1, N))),
    ekka_membership:announce(join).

member(I) ->
    Node = list_to_atom("n" ++ integer_to_list(I) ++ "@127.0.0.1"),
    #member{node   = Node,
            addr   = {{127,0,0,1}, 5000 + I},
            guid   = ekka_guid:gen(),
            hash   = 1000 * I,
            status = up,
            mnesia = running,
            ltime  = erlang:timestamp()
           }.
