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
        still_unreachable(DeadNodes) andalso select_target(Nodes) =:= Node
    end,
    ekka_cluster:join(Node, {auto, StillPreferred}).

still_unreachable([]) ->
    true;
still_unreachable(Nodes) ->
    %% Bound the entire check since net_adm:ping/1 has no timeout.
    rpc:call(node(), lists, any, [fun ekka_node:is_aliving/1, Nodes], ?PROBE_TIMEOUT) =:= false.

%% Keep self in the election only if the strategy returned it. A configured
%% external seed must remain eligible even when the local node started first.
select_target([Node]) ->
    Node;
select_target(Nodes) ->
    %% db_nodes can open the on-disk schema while a peer is replacing it.
    %% Use only the in-memory schema, including copies on stopped members.
    case probe(Nodes, mnesia, table_info, [schema, all_nodes]) of
        {ok, Replies} ->
            case [N || {N, Peers} <- lists:zip(Nodes, Replies), Peers =/= [N]] of
                [] -> find_oldest_node(Nodes);
                Clustered -> find_oldest_node(Clustered)
            end;
        error -> false
    end.

find_oldest_node([Node]) ->
    Node;
find_oldest_node(Nodes) ->
    case probe(Nodes, ekka_membership, local_member, []) of
        {ok, Members} -> (ekka_membership:oldest(Members))#member.node;
        error -> false
    end.

probe(Nodes, Mod, Fun, Args) ->
    {Replies, BadNodes} = rpc:multicall(Nodes, Mod, Fun, Args, ?PROBE_TIMEOUT),
    %% Remote exceptions appear in Replies even when BadNodes is empty.
    Invalid = [N || {N, R} <- lists:zip(Nodes -- BadNodes, Replies), not valid_reply(Fun, N, R)],
    case BadNodes ++ Invalid of
        [] -> {ok, Replies};
        Failed ->
            ?LOG(info, "Retrying discovery after incomplete ~p:~p replies from ~p", [Mod, Fun, Failed]),
            error
    end.

valid_reply(table_info, Node, Peers) when is_list(Peers) ->
    lists:member(Node, Peers) andalso lists:all(fun erlang:is_atom/1, Peers);
valid_reply(local_member, Node, #member{node = Node, guid = Guid}) -> is_binary(Guid);
valid_reply(_, _, _) -> false.

log_error(Format, {error, Reason}) ->
    ?LOG(error, Format ++ " error: ~p", [Reason]);
log_error(_Format, _Ok) ->
    ok.
