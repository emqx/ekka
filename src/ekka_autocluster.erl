%%--------------------------------------------------------------------
%% Copyright (c) 2019-2022 EMQ Technologies Co., Ltd. All Rights Reserved.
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

-module(ekka_autocluster).

-behavior(gen_server).

-include("ekka.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

%% API
-export([ enabled/0
        , run/1
        , unregister_node/0
        ]).

%% gen_server callbacks
-export([ init/1
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        ]).

-define(SERVER, ?MODULE).

-ifdef(TEST).
-export([discover_and_join/2]).
-endif.

-define(LOG(Level, Format, Args),
        logger:Level("Ekka(AutoCluster): " ++ Format, Args)).

%% ms
-define(DISCOVER_AND_JOIN_RETRY_INTERVAL, 5000).
-define(PROBE_TIMEOUT, 5000).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% API
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

-spec enabled() -> boolean().
enabled() ->
    case ekka:env(cluster_discovery) of
        {ok, {manual, _}} -> false;
        {ok, _Strategy}   -> true;
        undefined         -> false
    end.

-spec run(atom()) -> ok | ignore.
run(App) ->
    ?tp(ekka_autocluster_run, #{app => App}),
    case enabled() andalso gen_server:start({local, ?SERVER}, ?MODULE, [App], []) of
        {ok, _Pid} ->
            ok;
        {error, {already_started, _}} ->
            ignore;
        false ->
            ignore
    end.

-spec unregister_node() -> ok.
unregister_node() ->
    with_strategy(
      fun(Mod, Options) ->
          log_error("Unregister", ekka_cluster_strategy:unregister(Mod, Options))
      end).

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% gen_server callbacks
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

-record(s,
        { application :: atom()
        }).

init([App]) ->
    group_leader(whereis(init), self()),
    self() ! loop,
    {ok, #s{ application = App
           }}.

handle_info(loop, S = #s{application = App}) ->
    ?tp(ekka_autocluster_loop, #{}),
    wait_application_ready(App, 10),
    JoinResult = discover_and_join(),
    case is_discovery_complete(JoinResult) of
        true ->
            ?tp(ekka_autocluster_complete, #{app => App}),
            {stop, normal, S};
        false ->
            timer:send_after(?DISCOVER_AND_JOIN_RETRY_INTERVAL, loop),
            {noreply, S}
    end;
handle_info(_, S) ->
    {noreply, S}.

is_discovery_complete(ignore) ->
    true;
is_discovery_complete(JoinResult) ->
    %% Check if the node joined cluster?
    NodeInCluster = ekka_mnesia:is_node_in_cluster(),
    %% Possibly there are nodes outside the cluster; keep trying if
    %% so.
    NoNodesOutside = JoinResult =:= ok,
    ?tp(ekka_maybe_run_app_again,
        #{ node_in_cluster  => NodeInCluster
         , no_nodes_outside => NoNodesOutside
         }),
    NodeInCluster andalso NoNodesOutside.

handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast(_Req, S) ->
    {noreply, S}.

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Internal functions
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

wait_application_ready(_App, 0) ->
    timeout;
wait_application_ready(App, Retries) ->
    case ekka_node:is_running(App) of
        true  -> ok;
        false -> timer:sleep(1000),
                 wait_application_ready(App, Retries - 1)
    end.

-spec discover_and_join() -> ok | ignore | error.
discover_and_join() ->
    with_strategy(
      fun(Mod, Options) ->
        try ekka_cluster_strategy:lock(Mod, Options) of
            ok ->
                discover_and_join(Mod, Options);
            ignore ->
                timer:sleep(rand:uniform(3000)),
                discover_and_join(Mod, Options);
            {error, Reason} ->
                ?LOG(error, "AutoCluster stopped for lock error: ~p", [Reason]),
                error
        after
            log_error("Unlock", ekka_cluster_strategy:unlock(Mod, Options))
        end
      end).

with_strategy(Fun) ->
    case ekka:env(cluster_discovery) of
        {ok, {manual, _}} ->
            ignore;
        {ok, {Strategy, Options}} ->
            Fun(strategy_module(Strategy), Options);
        undefined ->
            ignore
    end.

strategy_module(Strategy) ->
    case code:is_loaded(Strategy) of
        {file, _} -> Strategy; %% Provider?
        false     -> list_to_atom("ekka_cluster_" ++  atom_to_list(Strategy))
    end.

-spec discover_and_join(module(), ekka_cluster_strategy:options()) -> ok | ignore | error.
discover_and_join(Mod, Options) ->
    ?tp(ekka_autocluster_discover_and_join, #{mod => Mod}),
    try ekka_cluster_strategy:discover(Mod, Options) of
        {ok, Nodes} ->
            {AliveNodes, DeadNodes} = lists:partition(fun ekka_node:is_aliving/1, lists:usort(Nodes)),
            Res = maybe_join(Mod, AliveNodes, DeadNodes),
            ?LOG(debug, "join result: ~p", [Res]),
            %% The first etcd member must register even when discovery returned no nodes.
            Registered = ekka_cluster_strategy:register(Mod, Options),
            log_error("Register", Registered),
            case {DeadNodes, Registered, Res} of
                {_, _, {error, {explicit_join_required, Name}}} ->
                    ?LOG(warning, "Automatic join refused for removed member ~p. Back up local data "
                         "before joining explicitly. Stop the old instance before replacing it.", [Name]),
                    ignore;
                {[_ | _], _, _} ->
                    ?LOG(warning, "discovered nodes outside cluster: ~p", [DeadNodes]),
                    error;
                {[], {error, _}, _} -> error;
                {[], _, {error, _}} -> error;
                {[], _, _} -> Res
            end;
        {error, Reason} ->
            ?LOG(error, "Discovery error: ~p", [Reason]),
            error
    catch
        _:Error:Stacktrace ->
            ?LOG(error, "Discover error: ~p~n~p", [Error, Stacktrace]),
            error
    end.

-spec maybe_join(module(), [node()], [node()]) -> ignore | ok | {error, _}.
maybe_join(_, [], _) ->
    {error, no_member};
%% A dynamic provider may publish other nodes after first returning only self.
maybe_join(ekka_cluster_static, [Self], []) when Self =:= node() ->
    ignore;
maybe_join(_, Nodes, DeadNodes) ->
    case ekka_mnesia:is_node_in_cluster() of
        true -> ignore;
        false -> join_with(select_target(Nodes), Nodes, DeadNodes)
    end.

join_with(false, _, _) ->
    {error, no_member};
join_with(Self, _, _) when Self =:= node() ->
    ok;
join_with(Node, Nodes, DeadNodes) ->
    ?LOG(info, "joining with ~p", [Node]),
    %% Recheck the election under the join locks without re-entering the provider.
    StillPreferred = fun() ->
        no_seed_reply(DeadNodes)
            andalso no_other_target(Node, Nodes)
            andalso select_target(Nodes) =:= Node
            andalso still_disconnected(DeadNodes)
    end,
    ekka_cluster:join(Node, {auto, StillPreferred}).

%% A late seed can win the election before another target's first join is
%% visible in its schema. Check before rereading schemas, while holding our target.
no_other_target(Target, Nodes) ->
    Incoming = {{ekka_join, '_'}, incoming, '_'},
    all_reply(lists:delete(Target, Nodes), ets, match_object, [global_locks, Incoming], []).

no_seed_reply([]) ->
    true;
no_seed_reply(Nodes) ->
    %% Reconnect in parallel. A timeout alone does not contradict a failed ping.
    {Replies, _} = rpc:multicall(Nodes, erlang, node, [], ?PROBE_TIMEOUT),
    Replies =:= [].

still_disconnected([]) ->
    true;
still_disconnected(Nodes) ->
    %% A connection can complete after the RPC deadline, during the election.
    Connected = nodes(connected),
    not lists:any(fun(N) -> lists:member(N, Connected) end, Nodes).

%% A configured external seed remains eligible even if the local node started first.
select_target([Self]) when Self =:= node() ->
    Self;
select_target(Nodes) ->
    %% db_nodes can open the on-disk schema while a peer is replacing it.
    case probe(Nodes, mnesia, table_info, [schema, all_nodes], fun fresh_seeds/2) of
        {ok, Schemas} ->
            case [{N, Peers} || {N, Peers} <- Schemas, Peers =/= [N]] of
                [] -> find_oldest_node(Schemas);
                Clustered -> find_oldest_node(Clustered)
            end;
        error -> false
    end.

%% Distribution can start before Mnesia. A stopped node with a persisted
%% schema could hide an existing cluster and must still veto the election.
fresh_seeds(Missing, _Ready) ->
    Nodes = [N || {N, {badrpc, {'EXIT', {aborted, {no_exists, schema, all_nodes}}}}} <- Missing],
    length(Nodes) =:= length(Missing) andalso
        all_reply(Nodes, mnesia, system_info, [is_running], no) andalso
        all_reply(Nodes, mnesia_monitor, use_dir, [], false).

find_oldest_node([]) ->
    false;
find_oldest_node([{Node, _}]) ->
    Node;
find_oldest_node(Schemas) ->
    Nodes = [N || {N, _} <- Schemas],
    CanSkip = fun(Missing, Ready) -> copying_peers(Missing, Ready, maps:from_list(Schemas)) end,
    case probe(Nodes, ekka_membership, local_member, [], CanSkip) of
        {ok, Members} -> (ekka_membership:oldest([M || {_, M} <- Members]))#member.node;
        error -> false
    end.

%% While copying tables a joiner's membership service is stopped. Only
%% skip it if a ready peer and the joiner list each other in their schemas.
copying_peers(Missing, Ready, Schemas) ->
    Covered = fun
        ({N, {badrpc, _}}) ->
            Peers = maps:get(N, Schemas),
            lists:any(fun({Peer, _}) ->
                lists:member(Peer, Peers) andalso lists:member(N, maps:get(Peer, Schemas))
            end, Ready);
        (_) -> false
    end,
    lists:all(Covered, Missing) andalso
        all_reply([N || {N, _} <- Missing], erlang, whereis, [ekka_membership], undefined).

all_reply(Nodes, Mod, Fun, Args, Expected) ->
    rpc:multicall(Nodes, Mod, Fun, Args, ?PROBE_TIMEOUT) =:=
        {lists:duplicate(length(Nodes), Expected), []}.

probe(Nodes, Mod, Fun, Args, CanSkip) ->
    case rpc:multicall(Nodes, Mod, Fun, Args, ?PROBE_TIMEOUT) of
        {Replies, []} ->
            %% Remote exceptions appear in Replies even when BadNodes is empty.
            {Ready, Missing} = lists:partition(
                fun({N, R}) -> valid_reply(Fun, N, R) end, lists:zip(Nodes, Replies)),
            case Missing =:= [] orelse CanSkip(Missing, Ready) of
                true -> {ok, Ready};
                false -> incomplete_probe(Mod, Fun, [N || {N, _} <- Missing])
            end;
        {_, BadNodes} ->
            incomplete_probe(Mod, Fun, BadNodes)
    end.

incomplete_probe(Mod, Fun, Nodes) ->
    ?LOG(info, "Retrying discovery after incomplete ~p:~p replies from ~p", [Mod, Fun, Nodes]),
    error.

valid_reply(table_info, Node, Peers) when is_list(Peers) ->
    lists:member(Node, Peers) andalso lists:all(fun erlang:is_atom/1, Peers);
valid_reply(local_member, Node, #member{node = Node, guid = Guid}) -> is_binary(Guid);
valid_reply(_, _, _) -> false.

log_error(Format, {error, Reason}) ->
    ?LOG(error, Format ++ " error: ~p", [Reason]);
log_error(_Format, _Ok) ->
    ok.
