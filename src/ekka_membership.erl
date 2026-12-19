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

-module(ekka_membership).

-behaviour(gen_server).

-include("ekka.hrl").
-include("ekka_quorum.hrl").

-export([start_link/0, stop/0]).
-export([upgrade_membership_table/0]).

%% Ring API
-export([ring/0, ring/1]).

%% Members API
-export([ local_member/0
        , lookup_member/1
        , members/0
        , members/1
        , is_member/1
        , oldest/1
        ]).

-export([ leader/0
        , nodelist/0
        , nodelist/1
        , coordinator/0
        , coordinator/1
        ]).

-export([is_converged/0, is_all_alive/0, all_alive/0, unreachable_members/0]).

%% Monitor API
-export([monitor/3, replace_monitor/2]).

%% Announce API
-export([announce/1]).

%% Ping/Pong API
-export([ping/2, pong/2]).

%% On Node/Mnesia Status
-export([ node_up/1
        , node_down/1
        , mnesia_up/1
        , mnesia_down/1
        ]).

%% On Cluster Status
-export([ partition_occurred/1
        , partition_healed/1
        ]).

%% gen_server Callbacks
-export([ init/1
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , terminate/2
        , code_change/3
        ]).

-record(state, {monitors, events}).

-type(event_type() :: partition | membership).

-define(SERVER, ?MODULE).
-define(TABLE_KEY, {?MODULE, table}).
-define(TABLE_OPTS, [ordered_set, protected, {keypos, #member.node}, {read_concurrency, true}]).
-define(LOG(Level, Format, Args),
        logger:Level("Ekka(Membership): " ++ Format, Args)).

-spec(start_link() -> {ok, pid()} | {error, term()}).
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec(stop() -> ok).
stop() ->
    gen_server:stop(?SERVER).

-spec upgrade_membership_table() -> ok.
upgrade_membership_table() ->
    call(upgrade_membership_table).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec(ring() -> [member()]).
ring() ->
    lists:keysort(#member.hash, members()).

-spec(ring(up | down) -> [member()]).
ring(up) ->
    Up = up_ring(),
    case lists:all(fun is_known/1, Up) of
        true -> Up;
        false ->
            %% A first mnesia_up may still be checking a join. Wait for that
            %% decision, but never drop an unconfirmed member on timeout.
            try gen_server:call(?SERVER, up_ring, 1000) of
                Ring when is_list(Ring) -> Ring;
                _ -> []
            catch exit:_ -> []
            end
    end;
ring(down) ->
    lists:keysort(#member.hash, members(down)).

up_ring() ->
    {Up, Others} = lists:partition(fun(M) -> M#member.status =:= up end, members()),
    %% Inserting nodes preserves the first existing successor of each key
    %% unless enough joiners precede it to fill the entire new quorum.
    Pending = length([N || #member{node = N, status = joining, mnesia = running,
                                   guid = undefined} <- Others]),
    case Pending > 0 andalso Pending >= ?QUORUM_SIZE(length(Up) + Pending) of
        true -> [];
        false -> lists:keysort(#member.hash, Up)
    end.

-spec(local_member() -> member() | false).
local_member() ->
    lookup_member(node()).

-spec(lookup_member(node()) -> member() | false).
lookup_member(Node) ->
    case lookup(Node) of [M] -> M; [] -> false end.

-spec(is_member(node()) -> boolean()).
is_member(Node) ->
    ets:member(table(), Node).

-spec(members() -> [member()]).
members() ->
    ets:tab2list(table()).

-spec(members(up | down) -> [member()]).
members(Status) ->
    [M || M = #member{status = St} <- members(), St =:= Status].

%% Get leader node of the members. Incomplete members are ignored while their
%% identity is being fetched; the local node is the fallback until one is known.
-spec(leader() -> node()).
leader() ->
    case oldest_known(members()) of
        undefined -> node();
        Member -> Member#member.node
    end.

%% Get coordinator node from all the alive members
-spec(coordinator() -> node() | undefined).
coordinator() ->
    node_of(oldest_known(members(up))).

%% Get Coordinator from nodes
-spec(coordinator(list(node())) -> node() | undefined).
coordinator(Nodes) ->
    Known = [M || Node <- Nodes,
                  M <- [lookup_member(Node)],
                  M =/= false,
                  is_known(M)],
    node_of(oldest(Known)).

node_of(#member{node = Node}) -> Node;
node_of(undefined) -> undefined.

%% Get oldest member.
oldest([]) ->
    undefined;
oldest(Members) ->
    hd(lists:sort(fun compare/2, Members)).

oldest_known(Members) ->
    case [M || M <- Members, is_known(M)] of
        [] -> undefined;
        Known -> oldest(Known)
    end.

is_known(#member{guid = Guid, hash = Hash}) ->
    Guid =/= undefined andalso Hash =/= undefined.

%% @private
compare(M1, M2) ->
    M1#member.guid < M2#member.guid.

-spec(nodelist() -> [node()]).
nodelist() ->
    [Node || #member{node = Node} <- members()].

-spec(nodelist(up | down) -> [node()]).
nodelist(Status) ->
    [Node || #member{node = Node} <- members(Status)].

-spec(is_converged() -> boolean()).
is_converged() ->
    try
        Members = ekka_mnesia:cluster_nodes(all),
        lists:all(fun(Node) -> is_converged_member(Node) end, Members)
    catch
        _:_ -> false
    end.

is_converged_member(Node) ->
    case lookup_member(Node) of
        false -> false;
        Member -> is_known(Member)
    end.

-spec(is_all_alive() -> boolean()).
is_all_alive() ->
    all_alive() =:= true.

%% @doc Return the schema members that are not currently connected.
-spec(all_alive() -> true | {false, [node()]}).
all_alive() ->
    case unreachable_members() of
        [] -> true;
        Missing -> {false, Missing}
    end.

-spec(unreachable_members() -> [node()]).
unreachable_members() ->
    ekka_mnesia:cluster_nodes(all) -- [node() | nodes()].

-spec(monitor(event_type(), pid() | function(), boolean()) -> ok).
monitor(Type, PidOrFun, OnOff) ->
    call({monitor, {Type, PidOrFun, OnOff}}).

-spec(replace_monitor(event_type(), function()) -> ok).
replace_monitor(Type, Fun) when is_function(Fun) ->
    call({replace_monitor, {Type, Fun}}).

-spec(announce(join | leave | heal | {force_leave, node()}) -> ok).
announce(Action) ->
    call({announce, Action}).

-spec(ping(node(), member()) -> ok).
ping(Node, Member) ->
    case ekka_node:is_aliving(Node) of
        true  -> ping(Node, Member, 5);
        false -> ignore
    end.

ping(Node, _Member, 0) ->
    ?LOG(error, "Failed to ping ~s~n", [Node]);
ping(Node, Member, Retries) ->
    case ekka_node:is_running(Node, ekka) of
        true  -> cast(Node, {ping, Member});
        false -> timer:sleep(1000),
                 ping(Node, Member, Retries -1)
    end.

pong(Node, Member) ->
    cast(Node, {pong, Member}).

-spec(node_up(node()) -> ok).
node_up(Node) ->
    cast({node_up, Node}).

-spec(node_down(node()) -> ok).
node_down(Node) ->
    cast({node_down, Node}).

-spec(mnesia_up(node()) -> ok).
mnesia_up(Node) ->
    cast({mnesia_up, Node}).

-spec(mnesia_down(node()) -> ok).
mnesia_down(Node) ->
    cast({mnesia_down, Node}).

-spec partition_occurred(node()) -> ok.
partition_occurred(Node) ->
    cast({partition_occurred, Node}).

-spec partition_healed(node()) -> ok.
partition_healed(Node) ->
    cast({partition_healed, Node}).

%% @private
cast(Msg) ->
    gen_server:cast(?SERVER, Msg).

%% @private
cast(Node, Msg) ->
    gen_server:cast({?SERVER, Node}, Msg).

%% @private
call(Req) ->
    gen_server:call(?SERVER, Req).

%%--------------------------------------------------------------------
%% gen_server Callbacks
%%--------------------------------------------------------------------

init([]) ->
    _ = ets:new(membership, [named_table | ?TABLE_OPTS]),
    IsMnesiaRunning = case lists:member(node(), ekka_mnesia:running_nodes()) of
                          true  -> running;
                          false -> stopped
                      end,
    LocalMember = with_hash(#member{node = node(), guid = ekka_guid:gen(),
                                    status = up, mnesia = IsMnesiaRunning,
                                    ltime = erlang:timestamp()
                                   }),
    true = ets:insert(membership, LocalMember),
    persistent_term:put(?TABLE_KEY, ets:whereis(membership)),
    lists:foreach(fun(Node) ->
                      spawn(?MODULE, ping, [Node, LocalMember])
                  end, ekka_mnesia:cluster_nodes(all) -- [node()]),
    {ok, #state{monitors = [], events = []}}.

with_hash(Member = #member{node = Node, guid = Guid}) ->
    Member#member{hash = erlang:phash2({Node, Guid}, trunc(math:pow(2, 32) - 1))}.

handle_call(up_ring, _From, State) ->
    reply(up_ring(), State);

handle_call(upgrade_membership_table, _From, State) ->
    Tab = table(),
    case ets:info(Tab, read_concurrency) of
        false ->
            NewTab = ets:new(membership, ?TABLE_OPTS),
            true = ets:insert(NewTab, ets:tab2list(Tab)),
            %% Keep the named table alive for readers that selected it before the switch.
            persistent_term:put(?TABLE_KEY, NewTab);
        true -> ok
    end,
    {reply, ok, State};
handle_call({monitor, {Type, PidOrFun, true}}, _From, State) ->
    reply(ok, add_monitor({Type, PidOrFun}, State));

handle_call({monitor, {Type, PidOrFun, false}}, _From, State) ->
    reply(ok, del_monitor({Type, PidOrFun}, State));

handle_call({replace_monitor, {Type, Fun}}, _From, State) ->
    reply(ok, replace_monitor(Type, Fun, State));

handle_call({announce, Action}, _From, State)
    when Action == join; Action == leave; Action == heal ->
    Status = case Action of
                 join  -> joining;
                 heal  -> healing;
                 leave -> leaving
             end,
    _ = [cast(N, {Status, node()}) || N <- nodelist(), N =/= node()],
    reply(ok, State);

handle_call({announce, {force_leave, Node}}, _From, State) ->
    _ = [cast(N, {leaving, Node}) || N <- nodelist(), N =/= Node],
    reply(ok, State);

handle_call(Req, _From, State) ->
    ?LOG(error, "Unexpected call: ~p", [Req]),
    {reply, ignore, State}.

handle_cast({reconcile_removed_member, Node}, State) ->
    Deleted = ekka_member_removal:with_lock(Node, fun() ->
        case {ekka_removal_worker:outcome(Node), lookup_member(Node)} of
            {{removed, false}, #member{status = down}} -> ets:delete(table(), Node);
            _ -> false
        end
    end),
    case Deleted of
        true -> notify({node, leaving, Node}, State);
        _ -> ok
    end,
    {noreply, State};

handle_cast({node_up, Node}, State) ->
    ?LOG(info, "Node ~s up", [Node]),
    case ekka_mnesia:is_node_in_cluster(Node) of
        true ->
            member_up(Node, ekka_mnesia:cluster_status(Node));
        false -> ignore
    end,
    notify({node, up, Node}, State),
    {noreply, State};

handle_cast({node_down, Node}, State) ->
    ?LOG(info, "Node ~s down", [Node]),
    case lookup(Node) of
        [#member{status = leaving}] ->
            ets:delete(table(), Node);
        [Member] ->
            insert(Member#member{status = down});
        [] -> ignore
    end,
    notify({node, down, Node}, State),
    {noreply, State};

handle_cast({joining, Node}, State) ->
    ?LOG(info, "Node ~s joining", [Node]),
    case lookup(Node) of
        [] -> insert(#member{node = Node, status = joining});
        [#member{guid = undefined}] -> ok;
        [Member] -> insert(Member#member{status = joining})
    end,
    notify({node, joining, Node}, State),
    {noreply, State};

handle_cast({healing, Node}, State) ->
    ?LOG(info, "Node ~s healing", [Node]),
    case lookup(Node) of
        [Member] -> insert(Member#member{status = healing});
        []       -> ignore
    end,
    notify({node, healing, Node}, State),
    {noreply, State};

handle_cast({ping, Member = #member{node = Node}}, State) ->
    pong(Node, local_member()),
    insert(Member#member{mnesia = ekka_mnesia:cluster_status(Node)}),
    {noreply, State};

handle_cast({pong, Member = #member{node = Node}}, State) ->
    insert(Member#member{mnesia = ekka_mnesia:cluster_status(Node)}),
    {noreply, State};

handle_cast({leaving, Node}, State) ->
    ?LOG(info, "Node ~s leaving", [Node]),
    case lookup(Node) of
        [#member{status = down}] ->
            ets:delete(table(), Node);
        [Member] ->
            insert(Member#member{status = leaving});
        [] -> ignore
    end,
    notify({node, leaving, Node}, State),
    {noreply, State};

handle_cast({mnesia_up, Node}, State) ->
    ?LOG(info, "Mnesia ~s up", [Node]),
    member_up(Node, running),
    spawn(?MODULE, pong, [Node, local_member()]),
    notify({mnesia, up, Node}, State),
    {noreply, State};

handle_cast({mnesia_down, Node}, State) ->
    ?LOG(info, "Mnesia ~s down", [Node]),
    case lookup(Node) of
        [#member{status = leaving}] ->
            ets:delete(table(), Node);
        [Member = #member{status = joining, guid = undefined}] ->
            insert(Member#member{status = up, mnesia = stopped});
        [Member] ->
            insert(Member#member{mnesia = stopped});
        [] -> ignore
    end,
    notify({mnesia, down, Node}, State),
    {noreply, State};

handle_cast({partition_occurred, Node}, State) ->
    notify(partition, {occurred, Node}, State),
    {noreply, State};

handle_cast({partition_healed, Nodes}, State) ->
    notify(partition, {healed, Nodes}, State),
    {noreply, State};

handle_cast(Msg, State) ->
    ?LOG(error, "Unexpected cast: ~p", [Msg]),
    {noreply, State}.

handle_info({'DOWN', _MRef, process, DownPid, _Reason},
            State = #state{monitors = Monitors}) ->
    Left = [M || M = {{_, Pid}, _} <- Monitors, Pid =/= DownPid],
    {noreply, State#state{monitors = Left}};

handle_info({check_join, Node, Stamp}, State) ->
    case lookup(Node) of
        [#member{status = joining, ltime = Stamp} = Member] -> check_join(Member);
        _ -> ok
    end,
    {noreply, State};

handle_info(Info, State) ->
    ?LOG(error, "Unexpected info: ~p", [Info]),
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

table() ->
    %% An owner started before the upgrade has only the named table.
    persistent_term:get(?TABLE_KEY, membership).

lookup(Node) ->
    ets:lookup(table(), Node).

member_or_placeholder(Node, Status) ->
    case lookup(Node) of
        [Member] -> Member;
        [] -> #member{node = Node, status = Status}
    end.

member_up(Node, Mnesia) ->
    case lookup(Node) of
        [] when Mnesia =:= running ->
            %% Publish the incomplete member first. A recovering peer must
            %% block quorum acquisition until we know this is a fresh join.
            Member = #member{node = Node, status = up, mnesia = running},
            insert(Member),
            check_join(Member);
        [#member{status = joining, guid = undefined, mnesia = running}] when Mnesia =:= running ->
            ok;
        _ ->
            Member = member_or_placeholder(Node, up),
            insert(Member#member{status = up, mnesia = Mnesia})
    end.

%% Only an explicit join can stay outside the up ring until its ping arrives.
check_join(Member = #member{node = Node}) ->
    case rpc:call(Node, ekka_mnesia, joining_cluster, [node()], 1000) of
        true ->
            Stamp = erlang:timestamp(),
            ets:insert(table(), Member#member{status = joining, ltime = Stamp}),
            %% A failed copy may never send a ping.
            erlang:send_after(1000, self(), {check_join, Node, Stamp});
        _ ->
            insert(Member#member{status = up})
    end.

insert(Member) ->
    ets:insert(table(), Member#member{ltime = erlang:timestamp()}).

reply(Reply, State) ->
    {reply, Reply, State}.

notify(Event, State) ->
    notify(membership, Event, State).

notify(Type, Event, #state{monitors = Monitors}) ->
    Notify = fun(P) when is_pid(P) ->
                     P ! {Type, Event};
                (F) when is_function(F) ->
                     F({Type, Event})
             end,
    [Notify(PidOrFun) || {{T, PidOrFun}, _} <- Monitors, T == Type].

add_monitor({Type, PidOrFun}, S = #state{monitors = Monitors}) ->
    case lists:keymember({Type, PidOrFun}, 1, Monitors) of
        true  -> S;
        false ->
            MRef = case is_pid(PidOrFun) of
                       true -> erlang:monitor(process, PidOrFun);
                       _ -> undefined
                   end,
            S#state{monitors = [{{Type, PidOrFun}, MRef} | Monitors]}
    end.

del_monitor({Type, PidOrFun}, S = #state{monitors = Monitors}) ->
    case lists:keyfind({Type, PidOrFun}, 1, Monitors) of
        false -> S;
        {_, MRef} ->
            is_pid(PidOrFun) andalso erlang:demonitor(MRef, [flush]),
            S#state{monitors = lists:delete({{Type, PidOrFun}, MRef}, Monitors)}
    end.

replace_monitor(Type, Fun, S = #state{monitors = Monitors}) ->
    %% Replace function callbacks for Type; process monitors are kept.
    Remaining = [M || M = {{T, PidOrFun}, _} <- Monitors,
                       T =/= Type orelse not is_function(PidOrFun)],
    add_monitor({Type, Fun}, S#state{monitors = Remaining}).
