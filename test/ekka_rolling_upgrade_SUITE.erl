%% Rolling upgrade from EMQX Enterprise e4.4.38 (ekka 0.8.1.18).
-module(ekka_rolling_upgrade_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(BASE, "0.8.1.18").
-define(TAB, ekka_autoheal_deferred).

all() -> [t_force_leave_after_deferred_table_creation, t_replan_on_old_leader].

init_per_suite(Config) ->
    Priv = proplists:get_value(priv_dir, Config),
    Old = filename:join(Priv, "ekka-" ++ ?BASE),
    New = filename:join(Priv, "ekka-current"),
    ok = prepare_base(Old),
    ok = prepare_upgrade(New),
    [{old, Old}, {new, New} | Config].

end_per_suite(_) -> ok.

%% Use the released sources, including their Mnesia boot/copy hooks and RPC exports.
prepare_base(Dir) ->
    Ebin = filename:join(Dir, "ebin"),
    ok = filelib:ensure_dir(filename:join(Ebin, "ekka.app")),
    Archive = filename:join(Dir, "base.tar"),
    Suite = proplists:get_value(source, ?MODULE:module_info(compile)),
    Repo = filename:dirname(filename:dirname(Suite)),
    Git = open_port({spawn_executable, os:find_executable("git")}, [exit_status,
        {cd, Repo}, {args, ["archive", "-o", Archive, ?BASE, "src", "include"]}]),
    receive {Git, {exit_status, Status}} -> ?assertEqual(0, Status) end,
    ok = erl_tar:extract(Archive, [{cwd, Dir}]),
    Modules = [begin
        {ok, Mod} = compile:file(File, [debug_info, report_errors, {outdir, Ebin},
                                        {i, filename:join(Dir, "include")}]),
        Mod
    end || File <- filelib:wildcard(filename:join([Dir, "src", "*.erl"]))],
    {ok, [{application, ekka, Props}]} = file:consult(filename:join([Dir, "src", "ekka.app.src"])),
    App = {application, ekka, [{modules, Modules}, {vsn, ?BASE} |
                               proplists:delete(modules, proplists:delete(vsn, Props))]},
    write_term(filename:join(Ebin, "ekka.app"), App).

prepare_upgrade(Dir) ->
    Ebin = filename:join(Dir, "ebin"),
    ok = filelib:ensure_dir(filename:join(Ebin, "ekka.app")),
    Built = code:lib_dir(ekka, ebin),
    Files = ["ekka.app" | [filename:basename(F) || F <- filelib:wildcard(filename:join(Built, "*.beam"))]],
    [{ok, _} = file:copy(filename:join(Built, F), filename:join(Ebin, F)) || F <- Files],
    {ok, [{application, ekka, Props}]} = file:consult(filename:join(Ebin, "ekka.app")),
    Bindings = erl_eval:add_binding('VSN', proplists:get_value(vsn, Props), erl_eval:new_bindings()),
    {ok, Appup} = file:script(filename:join(code:lib_dir(ekka, src), "ekka.appup.src"), Bindings),
    write_term(filename:join(Ebin, "ekka.appup"), Appup).

write_term(Path, Term) ->
    file:write_file(Path, io_lib:format("~p.~n", [Term])).

init_per_testcase(_, Config) ->
    Nodes = [C, A, B] = [ekka_ct:start_slave(node, N) || N <- [ru38c, ru38a, ru38b]],
    try
        [begin
            true = rpc:call(N, code, replace_path, [ekka, filename:join(proplists:get_value(old, Config), "ebin")]),
            ok = ekka_autoheal_SUITE:init_app_envs(N),
            ok = rpc:call(N, ekka, start, []),
            {ok, ?BASE} = rpc:call(N, application, get_key, [ekka, vsn])
        end || N <- Nodes],
        [ok = rpc:call(N, ekka, join, [C]) || N <- [A, B]],
        [begin
            Monitor = rpc:call(N, erlang, whereis, [ekka_node_monitor]),
            {ok, _} = rpc:call(N, release_handler, upgrade_app, [ekka, proplists:get_value(new, Config)]),
            ?assert(is_pid(Monitor)),
            ?assertEqual(Monitor, rpc:call(N, erlang, whereis, [ekka_node_monitor])),
            true = rpc:call(N, erlang, function_exported, [ekka_autoheal, deliver_report, 3])
        end || N <- [A, B]],
        false = rpc:call(C, erlang, function_exported, [ekka_autoheal, accept_retained_reports, 1]),
        [{nodes, Nodes} | Config]
    catch Class:Reason:Stack ->
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        erlang:raise(Class, Reason, Stack)
    end.

end_per_testcase(_, Config) ->
    lists:foreach(fun ekka_ct:stop_slave/1, proplists:get_value(nodes, Config)).

t_force_leave_after_deferred_table_creation(Config) ->
    Nodes = [C, A, B] = proplists:get_value(nodes, Config),
    stopped = rpc:call(C, mnesia, stop, []),
    ok = ekka_autoheal_SUITE:wait_until(fun() ->
        lists:sort(rpc:call(A, mnesia, system_info, [running_db_nodes])) =:= lists:sort([A, B])
    end, 100),
    %% B's membership has recovered but its broker still cannot bind a listener.
    %% The already scheduled heal of C must wait, including across the failed first save.
    ok = rpc:call(B, meck, new, [ekka_cluster, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
        {error, {application_restart_failed, {listener_start_retrying, eaddrinuse}}}
    end]),
    ok = rpc:call(A, ekka_autoheal, continue_heal, [[B, C], [{ekka_autoheal, reported_heal}], 1, 1]),
    ok = ekka_autoheal_SUITE:wait_until(fun() ->
        {_, Held} = rpc:call(A, ekka_autoheal, planning_view, []),
        Held =:= [C]
    end, 100),
    ?assertNot(lists:member(?TAB, rpc:call(A, mnesia, system_info, [tables]))),
    ok = rpc:call(C, mnesia, start, []),
    ok = ekka_autoheal_SUITE:wait_until(fun() ->
        case rpc:call(A, mnesia, dirty_read, [?TAB, A]) of
            [{?TAB, A, Waits}] -> maps:values(Waits) =:= [{B, eaddrinuse, [C]}];
            _ -> false
        end
    end, 200),
    ?assertEqual(lists:sort(Nodes), lists:sort(rpc:call(A, mnesia, table_info, [?TAB, disc_copies]))),
    ok = rpc:call(C, mnesia, wait_for_tables, [[?TAB], 5000]),
    ok = rpc:call(C, ekka, force_leave, [B]),
    ?assertEqual(lists:sort([A, C]), lists:sort(rpc:call(C, mnesia, system_info, [db_nodes]))),
    ?assertEqual([B], rpc:call(B, mnesia, system_info, [db_nodes])).

t_replan_on_old_leader(Config) ->
    Nodes = [C, A, B] = proplists:get_value(nodes, Config),
    ok = ekka_autoheal_SUITE:wait_until(fun() -> rpc:call(A, ekka_membership, leader, []) =:= C end, 100),
    %% C is still leader but the visible minority is C, while the outstanding ticket targets B.
    [ok = rpc:call(N, meck, new, [ekka_mnesia, [passthrough, no_link]]) || N <- Nodes],
    ok = ekka_autoheal_SUITE:install_majority_view(A, B, C),
    ok = rpc:call(A, ?MODULE, check_replan, [C, B]).

check_replan(Leader, Target) ->
    %% Resume an outstanding ticket on the live upgraded monitor.
    %% Trace the outbound request: a cast silently returns true to the sender
    %% even when the old leader's RPC process crashes with undef.
    Ref = make_ref(),
    Ticket = make_ref(),
    Key = {ekka_autoheal, deferred},
    Waits = #{Ref => {dispatch, Ticket, [Target]}},
    persistent_term:put(Key, Waits),
    Monitor = whereis(ekka_node_monitor),
    1 = erlang:trace(Monitor, true, [call]),
    [1 = erlang:trace_pattern({rpc, F, Arity}, true, []) || {F, Arity} <- [{call, 5}, {cast, 4}]],
    Monitor ! {autoheal, {check_reporter, Ref}},
    receive
        {trace, Monitor, call, {rpc, Method, [Leader, ekka_autoheal, accept_retained_reports, [[]] | _]}} ->
            ?assertEqual(call, Method)
    after 5000 -> error(no_replan_request)
    end,
    [] = ekka_node_monitor:partitions(),
    ?assertEqual(Waits, persistent_term:get(Key)),
    ok.
