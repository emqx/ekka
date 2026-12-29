-module(ekka_member_restart_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(HELPER, ekka_member_state_SUITE).

suite() -> [{timetrap, {seconds, 90}}].
all() -> ekka_ct:all(?MODULE).

init_per_testcase(_, Config) ->
    Nodes = [ekka_member_admission_SUITE:start(Name) || Name <- [restart_a, restart_b, restart_c]],
    [{nodes, Nodes} | Config].

end_per_testcase(_, Config) ->
    lists:foreach(fun ekka_ct:stop_slave/1, proplists:get_value(nodes, Config)).

t_heal_after_mutual_removal(Config) ->
    [A, B, C] = mutual_removal(Config),
    %% Removing A on C leaves B's runtime join contact intact.
    ?assertEqual([A], info(B, extra_db_nodes)),
    ?assertEqual([], erpc:call(B, application, get_env, [mnesia, extra_db_nodes, []])),
    Before = erpc:call(B, erlang, whereis, [mnesia_monitor]),
    ?assertEqual(ok, erpc:call(B, ekka_cluster, heal, [shutdown_and_reboot], 10000)),
    After = erpc:call(B, erlang, whereis, [mnesia_monitor]),
    ?assert(is_pid(After) andalso After =/= Before),
    ?assertEqual([], info(B, extra_db_nodes)),
    assert_clusters([[A], [B, C]]).

t_manual_join_after_leave(Config) ->
    [A, B, C] = mutual_removal(Config),
    Id = ?HELPER:cookie(A),
    ?assertEqual({error, unclean_join_source}, erpc:call(B, ekka, join, [A])),
    assert_clusters([[A], [B, C]]),
    ok = erpc:call(C, ekka, leave, []),
    ?HELPER:await_enabled(C),
    ?HELPER:await_inventory(B, Id, #{A => {removed, 2}, B => {active, 1}, C => {removed, 2}}, []),
    ?assertEqual({error, {explicit_join_required, B}}, erpc:call(B, ekka_cluster, join, [A, auto])),
    assert_clusters([[A], [B], [C]]),
    ok = erpc:call(B, ekka, join, [A]),
    ?assertEqual({error, {explicit_join_required, C}}, erpc:call(C, ekka_cluster, join, [A, auto])),
    assert_clusters([[A, B], [C]]),
    ok = erpc:call(C, ekka, join, [A]),
    assert_clusters([[A, B, C]]).

t_configured_extra_blocks_cold_start(Config) ->
    [A, B, C] = mutual_removal(Config),
    ok = ?HELPER:stop_clean(B),
    B = ?HELPER:restart_vm(B),
    ok = erpc:call(B, application, set_env, [mnesia, extra_db_nodes, [A], [{persistent, true}]]),
    Test = self(),
    ok = erpc:call(B, ekka, callback, [mutual_removal, fun(Details) -> Test ! {alert, Details} end]),
    Request = erpc:send_request(B, ekka, start, []),
    receive {alert, #{node := B, peer := A}} -> ok
    after 5000 -> error(no_startup_warning) end,
    ?assertEqual(no_response, erpc:wait_response(Request, 750)),
    ?assertEqual(no, info(B, is_running)),
    ok = erpc:call(B, application, unset_env, [mnesia, extra_db_nodes, [{persistent, true}]]),
    ?assertEqual({response, ok}, erpc:wait_response(Request, 10000)),
    assert_clusters([[A], [B, C]]).

mutual_removal(Config) ->
    [A, B, C] = Nodes = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, join, [A]),
    ok = erpc:call(C, ekka, join, [B]),
    [begin
        true = erpc:call(A, erlang, set_cookie, [N, disconnected]),
        true = erpc:call(A, erlang, disconnect_node, [N])
     end || N <- [B, C]],
    [?HELPER:await(fun() -> lists:sort(info(N, running_db_nodes)) =:= Expected end)
     || {N, Expected} <- [{A, [A]}, {B, [B, C]}, {C, [B, C]}]],
    ok = erpc:call(A, ekka, force_leave, [B]),
    ok = erpc:call(A, ekka, force_leave, [C]),
    ok = erpc:call(C, ekka, force_leave, [A]),
    ?HELPER:await(fun() ->
        case erpc:call(B, ekka_member_snapshot, read, []) of
            {ok, #{members := #{A := {removed, 2}}}} -> true;
            _ -> false
        end
    end),
    [true = erpc:call(A, erlang, set_cookie, [N, erlang:get_cookie()]) || N <- [B, C]],
    pong = erpc:call(B, net_adm, ping, [A]),
    assert_clusters([[A], [B, C]]),
    Nodes.

assert_clusters(Clusters) ->
    [?assertEqual(Expected, lists:sort(info(N, Key)))
     || Expected <- Clusters, N <- Expected,
        Key <- [db_nodes, running_db_nodes]],
    ok.

info(N, Key) -> erpc:call(N, mnesia, system_info, [Key]).
