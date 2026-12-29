-module(ekka_member_admission).

-export([precheck/0, precheck/1, postcheck/0, status/0, await_evidence/0, evidence/2, observe/3, current/1]).
-export([identity/1, check_peer/2, check_notice/3]).
-export([join_source/4]).

-define(REJECTED, {?MODULE, rejected}).
-define(PEER_TIMEOUT, 2000).
-define(RECHECK, 500).

status() ->
    persistent_term:get(?REJECTED, ok).

precheck() ->
    precheck(normal).

precheck(Mode) ->
    case status() of
        ok ->
            case Mode =:= restart orelse mnesia:system_info(is_running) =:= no of
                true -> await(fun() -> inspect(ekka_member_snapshot:inspect()) end, 0);
                false -> ok
            end;
        Error -> Error
    end.

inspect(fresh) -> ok;
inspect(legacy) -> ok;
inspect({error, Reason}) -> reject(Reason);
inspect({ok, #{cluster_id := Id, local_generation := Grant, members := Saved}}) ->
    Local = maps:get(node(), Saved, undefined),
    case expired(Grant, Local) of
        true -> reject({expired, Id, Grant, Local});
        false -> probe(Id, Grant, Saved)
    end.

probe(Id, Grant, Saved) ->
    %% Runtime join targets disappear when Mnesia restarts.
    Schema = try mnesia:system_info(db_nodes) ++ application:get_env(mnesia, extra_db_nodes, [])
             catch exit:_ -> [] end,
    Seeds = case ekka:env(cluster_discovery) of
        {ok, {static, Options}} -> proplists:get_value(seeds, Options, []);
        _ -> []
    end,
    Peers = lists:usort([N || N <- Schema ++ Seeds, is_atom(N), N =/= node()]),
    Replies = erpc:multicall(Peers, ?MODULE, identity, [node()], ?PEER_TIMEOUT),
    Results = [{Peer, probe_peer({Id, Grant, maps:get(Peer, Saved, undefined)}, Summary)}
               || {Peer, {ok, Summary}} <- lists:zip(Peers, Replies)],
    Decisions = [D || {_, {trusted, D}} <- Results],
    Blocked = [N || {N, {excluded, _, _}} <- Results, lists:member(N, Schema)],
    case latest([maps:get(node(), Saved, undefined) | Decisions]) of
        conflict -> {wait, {conflicting_member_decisions, Id, node(), Decisions}};
        D ->
            case check_grant(Id, Grant, D) of
                ok ->
                    %% A startup snapshot cannot revoke peers before its own grant is checked.
                    lists:foreach(fun notify_excluded/1, Results),
                    case Blocked of
                        [] -> ok;
                        _ -> {wait, {excluded_schema_members, Blocked}}
                    end;
                Result -> Result
            end
    end.

probe_peer({Id, _, _} = Local, {Id, G, D} = Remote) when is_integer(G), G > 0 ->
    case classify(Local, Remote) of
        mutual -> {excluded, Local, Remote};
        stale -> {excluded, Local, Remote};
        unknown -> unknown;
        _ -> {trusted, D}
    end;
probe_peer(_, _) -> unknown.

notify_excluded({Peer, {excluded, Local, {_, G, _} = Remote}}) ->
    case classify(Local, Remote) of
        mutual -> warn_mutual(Peer, Local, Remote);
        stale -> notify(Peer, G, Local)
    end;
notify_excluded(_) -> ok.

%% Read only local, enabled evidence. Never ask a remote replica on behalf of a probe.
evidence(Id, Node) ->
    case current(Node) of
        {Id, _, {_, _} = D} -> {ok, D};
        _ -> unknown
    end.

current(Node) ->
    try current_member(Node)
    catch exit:{aborted, _} -> unknown
    end.

current_member(Node) ->
    case {ekka_member_state:protocol(), ekka_member_snapshot:cached()} of
        {enabled, {ok, #{cluster_id := Id, joining := false, local_generation := Grant, members := Saved}}} ->
            case mnesia:table_info(schema, cookie) of
                Id ->
                    D = ekka_member_state:local_decision(Node),
                    {Id, Grant, latest([D, maps:get(Node, Saved, undefined)])};
                _ -> unknown
            end;
        {legacy, _} -> legacy;
        _ -> unknown
    end.

%% A peer only needs the grant for the sender and the decision for its own name.
identity(Peer) ->
    case current(node()) of
        {Id, Grant, {active, Grant}} ->
            case current(Peer) of
                {Id, Grant, _} = Summary -> Summary;
                _ -> unknown
            end;
        legacy -> legacy;
        _ -> unknown
    end.

join_source(Peer, Mode, Id, Previous) ->
    case {ekka_member_state:join_source(Id), Mode, Previous} of
        {{error, unclean_join_source}, manual, {removed, _}} ->
            mutual_join_source(Peer, Id, Previous);
        {Result, _, _} -> Result
    end.

%% Only an explicit join may discard the last member's schema after a split.
mutual_join_source(Peer, Id, Previous) ->
    Self = node(),
    try
        [Self] = mnesia:system_info(db_nodes),
        [Self] = mnesia:system_info(running_db_nodes),
        {ok, #{cluster_id := Id, members := Members}} = ekka_member_state:inventory(),
        {ok, #{cluster_id := Id, joining := false, local_generation := Grant,
               members := Members}} = Source = ekka_member_snapshot:cached(),
        #{Self := {active, Grant}, Peer := {removed, _} = Decision} = Members,
        {Id, _, Previous} = Remote = erpc:call(Peer, ?MODULE, identity, [Self], ?PEER_TIMEOUT),
        mutual = classify({Id, Grant, Decision}, Remote),
        {ok, {standalone, Id, Source}}
    catch
        _:_ -> {error, unclean_join_source}
    end.

check_peer(Peer, Summary) ->
    check_peer(Peer, Summary, request).

check_notice(Peer, TargetGrant, Summary) when is_integer(TargetGrant), TargetGrant > 0 ->
    check_peer(Peer, Summary, {notice, TargetGrant});
check_notice(_, _, _) -> unknown.

check_peer(Peer, {Id, PeerGrant, D} = Remote, Source)
  when is_atom(Peer), Peer =/= node(), is_integer(PeerGrant), PeerGrant > 0 ->
    case identity(Peer) of
        {Id, Grant, _} = Local when Source =:= request; Source =:= {notice, Grant} ->
            case classify(Local, Remote) of
                mutual ->
                    warn_mutual(Peer, Local, Remote),
                    mutual;
                stale ->
                    Source =:= request andalso notify(Peer, PeerGrant, Local),
                    expired;
                expired ->
                    _ = observe(Id, Grant, D),
                    expired;
                Result -> Result
            end;
        {Id, _, _} -> unknown;
        {_, _, _} -> foreign;
        _ -> unknown
    end;
check_peer(_, legacy, _) -> legacy;
check_peer(_, _, _) -> unknown.

%% Removal advances the grant by one. A later removal also proves a replacement.
classify({_, _, {active, G}}, {_, PeerGrant, _}) when G > PeerGrant -> stale;
classify({_, _, {removed, G}}, {_, PeerGrant, _}) when G > PeerGrant + 1 -> stale;
classify({_, Grant, _}, {_, _, {active, G}}) when is_integer(G), G > Grant -> expired;
classify({_, _, conflict}, _) -> unknown;
classify({_, Grant, _}, {_, _, {removed, G}}) when is_integer(G), G > Grant + 1 -> expired;
classify({_, Grant, {removed, L}}, {_, PeerGrant, {removed, R}})
  when L =:= PeerGrant + 1, R =:= Grant + 1 -> mutual;
classify({_, _, {removed, L}}, {_, PeerGrant, _}) when L > PeerGrant -> stale;
classify({_, Grant, _}, {_, _, {removed, G}}) when is_integer(G), G > Grant -> expired;
classify({_, Grant, {active, PeerGrant}}, {_, PeerGrant, {active, Grant}}) -> valid;
classify(_, _) -> unknown.

notify(Peer, TargetGrant, Summary) ->
    Msg = {member_expired, node(), TargetGrant, Summary},
    erlang:send({ekka_node_monitor, Peer}, {'$gen_cast', Msg}, [noconnect]).

warn_mutual(Peer, {Id, Grant, {removed, L}}, {_, PeerGrant, {removed, R}}) ->
    Key = {?MODULE, mutual_removal, Peer},
    Now = erlang:monotonic_time(second),
    case get(Key) of
        {Id, L, R, Last} when Now - Last < 60 -> ok;
        _ ->
            put(Key, {Id, L, R, Now}),
            logger:critical("Mutual member removal: cluster=~p node=~p grant=~p peer=~p peer_grant=~p "
                            "local_removal=~p peer_removal=~p. Keeping both sides separate. "
                            "Stop writes, preserve both data sets and select a recovery source manually.",
                            [Id, node(), Grant, Peer, PeerGrant, L, R]),
            case ekka:callback(mutual_removal) of
                {ok, Alert} ->
                    Alert(#{node => node(), peer => Peer, grant => Grant, peer_grant => PeerGrant,
                            local_removal => L, peer_removal => R});
                undefined -> ok
            end
    end.

latest(Decisions) ->
    case lists:reverse(lists:usort([{G, S} || {S, G} <- Decisions])) of
        [] -> undefined;
        [{G, _}, {G, _} | _] -> conflict;
        [{G, S} | _] -> {S, G}
    end.

expired(Grant, {removed, G}) when is_integer(G) -> G > Grant;
expired(Grant, {active, G}) when is_integer(G) -> G > Grant;
expired(_, _) -> false.

check_grant(Id, Grant, Decision) ->
    case expired(Grant, Decision) of
        true -> reject({expired, Id, Grant, Decision});
        false -> ok
    end.

observe(Id, Grant, Decision) ->
    case current(node()) of
        {Id, Grant, D} when D =/= conflict ->
            check_grant(Id, Grant, latest([D, Decision]));
        _ -> ok
    end.

postcheck() ->
    await(fun verify/0, 0).

await(Check, Attempt) ->
    case status() of
        ok ->
            case Check() of
                {wait, local_member_replica} when Attempt =:= 0 ->
                    _ = mnesia:wait_for_tables([ekka_member_state], ?RECHECK),
                    await(Check, 1);
                {wait, Reason} ->
                    case Attempt rem 60 of
                        1 -> logger:warning("Member admission on ~p waiting for ~p", [node(), Reason]);
                        _ -> ok
                    end,
                    timer:sleep(?RECHECK),
                    await(Check, Attempt + 1);
                Result -> Result
            end;
        Error -> Error
    end.

verify() ->
    try
        Id = mnesia:table_info(schema, cookie),
        case {ekka_member_state:protocol(), ekka_member_snapshot:load()} of
            {_, {error, Reason}} -> reject(Reason);
            {_, {ok, #{joining := true}}} -> reject(incomplete_join);
            {_, {ok, #{cluster_id := Other}}} when Id =/= Other -> reject({wrong_cluster, Id, Other});
            {legacy, missing} -> ok;
            {legacy, {ok, #{local_generation := 1, members := M}}} when map_size(M) =:= 0 -> ok;
            {legacy, _} -> {wait, inconsistent_activation};
            {enabled, missing} -> reject({missing_identity, Id});
            {enabled, {ok, #{local_generation := Grant}}} -> verify_enabled(Id, Grant);
            {unavailable, _} -> {wait, protocol}
        end
    catch exit:{aborted, Reason0} -> {wait, Reason0}
    end.

verify_enabled(Id, Grant) ->
    case current(node()) of
        {Id, Grant, conflict} -> {wait, {conflicting_decisions, Id, node()}};
        {Id, Grant, D} ->
            case check_grant(Id, Grant, D) of
                ok when D =:= {active, Grant} -> reconcile(Grant);
                ok -> {wait, {active_grant, Grant, D}};
                Error -> Error
            end;
        _ -> {wait, member_identity}
    end.

reconcile(Grant) ->
    case ekka_member_state:local_ready() andalso ekka_member_state:sync(startup) of
        ok ->
            case {ekka_member_state:member(node()), ekka_member_state:local_decision(node()),
                  ekka_member_state:phase(node())} of
                {true, {active, Grant}, none} -> status();
                Other -> {wait, {local_membership, Other}}
            end;
        false -> {wait, local_member_replica};
        {error, Reason} -> {wait, Reason}
    end.

%% Shutdown and failed permanent starts must not tear down the expiry writer.
await_evidence() ->
    case status() of
        ok -> ok;
        {error, _} -> with_rejection_lock(fun() -> ok end)
    end.

with_rejection_lock(Fun) ->
    global:trans({?REJECTED, self()}, Fun, [node()]).

reject(Reason) ->
    with_rejection_lock(fun() ->
        case status() of
            ok ->
                Error = {error, {member_rejected, Reason}},
                persistent_term:put(?REJECTED, Error),
                logger:critical("Member ~p refused: ~p. Preserving ~ts and exiting",
                                [node(), Reason, ekka_mnesia:data_dir()]),
                %% Stop accepting clients even if local I/O stalls.
                Writer = self(),
                Stopper = spawn(fun() -> shutdown(Writer) end),
                try save_evidence(Reason) after Stopper ! {saved, Writer} end,
                Error;
            Error -> Error
        end
    end).

save_evidence({expired, Id, _, D}) ->
    case ekka_member_snapshot:observe(Id, #{node() => D}) of
        ok -> ok;
        {error, Reason} ->
            logger:critical("Failed to save expiry of ~p in ~ts: ~p. Keep this directory isolated",
                            [node(), ekka_mnesia:data_dir(), Reason])
    end;
save_evidence(_) -> ok.

shutdown(Writer) ->
    %% Autoheal can stop the application that spawned us while we wait for EMQX.
    true = group_leader(whereis(init), self()),
    Ref = monitor(process, Writer),
    try
        case ekka:callback(invalidated) of
            {ok, Stop} -> Stop();
            undefined -> ok
        end
    after
        receive
            {saved, Writer} -> demonitor(Ref, [flush]);
            {'DOWN', Ref, process, Writer, Reason} ->
                logger:critical("Expiry writer exited before confirming persistence: ~p", [Reason])
        end,
        try mnesia:stop() after init:stop(1) end
    end.
