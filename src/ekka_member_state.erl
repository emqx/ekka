-module(ekka_member_state).
-behaviour(gen_server).

-boot_mnesia({boot, []}).
-copy_mnesia({copy, []}).

-export([boot/0, copy/0, local_ready/0, protocol_ready/0, start_link/0, ensure_started/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-export([protocol/0, phase/1, decisions/0, register_pending/2, finish/2, member/1, with_lock/2]).
-export([ensure_retained_copy/1, attempt_result/3, pending_initiator/1]).

-export([lookup/1, rows/0, finish/3, decision/1, pending/1, receipt/3, legacy_operation/2, sync/1, repair_locked/1]).
-export([join_source/1, join_target/2, commit_join/4, cleanup/1, confirm_cleanup/1, local_decision/1]).
-export([diagnostics/1, inventory/0, legacy_identity/0, removed_generation/1]).

-include("ekka.hrl").

-record(ekka_member_state, {
    node,
    state,
    generation,
    attempt = undefined,
    extra = #{}
}).

-define(ATTRS, [node, state, generation, attempt, extra]).

-define(RETRY_MS, 10000).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

ensure_started() ->
    ok = ekka_cluster_sup:ensure_removal_workers(),
    case ekka_cluster_sup:start_child(?MODULE, []) of
        {ok, _} -> ok;
        {error, {already_started, Pid}} -> gen_server:cast(Pid, reconcile);
        Error -> Error
    end.

init([]) ->
    self() ! reconcile,
    {ok, undefined}.

handle_info(reconcile, Timer) ->
    case Timer of
        undefined -> ok;
        _ -> erlang:cancel_timer(Timer)
    end,
    case maintain() of
        {error, Reason} -> warn_once({maintenance, Reason});
        {blocked, Members} -> warn_once({activation_blocked, Members});
        _ -> erase(last_warning)
    end,
    {noreply, erlang:send_after(?RETRY_MS, self(), reconcile)};
handle_info({mnesia_table_event, {write, #ekka_member_state{node = Node}, _}}, State) ->
    _ = sync({event, Node}),
    {noreply, State};
handle_info({mnesia_table_event, {delete, {?MODULE, Node}, _}}, State) ->
    _ = sync({event, Node}),
    {noreply, State};
handle_info(_, State) ->
    {noreply, State}.

handle_call(activation_blockers, _, State) ->
    Blockers = case get(last_warning) of
        {{activation_blocked, Nodes}, _} -> Nodes;
        {{maintenance, _}, _} -> [node()];
        undefined -> []
    end,
    {reply, Blockers, State};
handle_call(_, _, State) -> {reply, {error, unsupported}, State}.
handle_cast({uncertain, Node, Details}, State) ->
    case put({uncertain, Node}, Details) of
        Details -> ok;
        _ -> logger:error("Member removal result is unconfirmed. Pending decision retained; "
                          "operator investigation required: ~p", [Details])
    end,
    {noreply, State};
handle_cast(reconcile, State) -> handle_info(reconcile, State);
handle_cast(_, State) -> {noreply, State}.

warn_once(Reason) ->
    Now = erlang:monotonic_time(second),
    case get(last_warning) of
        {Reason, Last} when Now - Last < 60 -> ok;
        _ ->
            put(last_warning, {Reason, Now}),
            logger:warning("Member protocol on ~p: mode=~p reason=~p; will retry",
                           [node(), protocol(), Reason])
    end.

boot() -> ensure_copy(boot).

copy() -> ensure_copy(copy).

ensure_copy(Mode) ->
    case mnesia:system_info(is_running) =:= yes andalso
         lists:member(node(), mnesia:table_info(schema, disc_copies)) of
        true ->
            case lists:member(?MODULE, mnesia:system_info(tables)) of
                true -> ensure_local_copy();
                false when Mode =:= boot ->
                    create_first_copy();
                false -> pending
            end;
        false -> pending
    end.

create_first_copy() ->
    Self = node(),
    case mnesia_schema:schema_transaction(fun() ->
        mnesia:write_lock_table(schema),
        %% Disconnected members of the old schema must not create independent table cookies.
        case mnesia:system_info(db_nodes) -- mnesia:system_info(running_db_nodes) of
            [] ->
                mnesia_schema:do_create_table([{name, ?MODULE}, {type, set},
                    {attributes, ?ATTRS}, {disc_copies, [Self]}]),
                ok;
            _ -> pending
        end
    end) of
        {atomic, pending} -> pending;
        Result -> verify_change(Result)
    end.

ensure_local_copy() ->
    case local_status() of
        unassigned ->
            case mnesia:table_info(?MODULE, active_replicas) of
                [] -> pending;
                [_ | _] -> verify_change(mnesia:add_table_copy(?MODULE, node(), disc_copies))
            end;
        Status -> Status
    end.

verify_change({atomic, ok}) -> local_status();
verify_change({aborted, {already_exists, ?MODULE}}) -> ensure_local_copy();
verify_change({aborted, {already_exists, ?MODULE, _}}) -> local_status();
verify_change({aborted, Reason}) -> {error, Reason}.

local_ready() ->
    try local_status() =:= ok
    catch exit:{aborted, _} -> false
    end.

local_status() ->
    Definition = {mnesia:table_info(?MODULE, type), mnesia:table_info(?MODULE, record_name),
                  mnesia:table_info(?MODULE, attributes), mnesia:table_info(?MODULE, local_content)},
    case Definition of
        {set, ?MODULE, ?ATTRS, false} ->
            case mnesia:table_info(?MODULE, storage_type) of
                disc_copies ->
                    case mnesia:table_info(?MODULE, where_to_read) of
                        Local when Local =:= node() -> ok;
                        _ -> pending
                    end;
                unknown -> unassigned;
                Other -> {error, {unexpected_copy_type, ?MODULE, Other}}
            end;
        _ -> {error, {unexpected_table_definition, ?MODULE, Definition}}
    end.

maintain() ->
    try
        case prepare_protocol() of
            enabled ->
                _ = mnesia:subscribe({table, ?MODULE, simple}),
                sync(periodic);
            Result -> Result
        end
    catch exit:{aborted, Reason} -> {error, Reason}
    end.

%% Re-read on notification: a network load can replace the row or the entire table.
sync(Mode) ->
    try
        Id = mnesia:table_info(schema, cookie),
        %% A disk fault must not mask expiry of an already verified local identity.
        case {read_rows(Mode), ekka_member_snapshot:cached()} of
            {{ok, Rows}, {ok, #{cluster_id := Id, joining := false, local_generation := Grant}}} ->
                Table = maps:from_list([{N, R} || #ekka_member_state{node = N} = R <- Rows]),
                case ekka_member_admission:observe(Id, Grant, decision(maps:get(node(), Table, undefined))) of
                    ok -> sync_snapshot(Mode, Id, Grant, Table);
                    Error -> Error
                end;
            {{error, _} = Error, _} -> Error;
            {_, {error, _} = Error} -> Error;
            _ -> {error, member_identity_unavailable}
        end
    catch exit:{aborted, Reason} -> {error, Reason}
    end.

sync_snapshot(Mode, Id, Grant, Table) ->
    case ekka_member_snapshot:read() of
        {ok, #{cluster_id := Id, joining := false, local_generation := Grant, members := Saved}} ->
            compare_members(Mode, Id, Table, Saved);
        {error, _} = Error -> Error;
        _ -> {error, member_identity_unavailable}
    end.

%% Dirty reads can follow where_to_read to a different node during a replica load.
read_rows(Mode) ->
    case local_ready() of
        true -> local_rows(Mode);
        false -> {error, local_member_replica}
    end.

local_rows({event, N}) ->
    case local_lookup(N) of
        {ok, Row} -> {ok, [Row]};
        missing -> {ok, []};
        unavailable -> {error, removal_table_unavailable}
    end;
local_rows(_) ->
    try checked_rows(ets:tab2list(?MODULE))
    catch error:badarg -> {error, removal_table_unavailable}
    end.

compare_members(Mode, Id, Table, Saved) ->
    Schema = mnesia:system_info(db_nodes),
    Offline = Schema -- mnesia:system_info(running_db_nodes),
    Names = case Mode of
        {event, Node} -> [Node];
        _ -> maps:keys(maps:merge(Table, Saved))
    end,
    {Updates, Repairs} = lists:foldl(fun(N, {New, Fix}) ->
        Row = maps:get(N, Table, undefined),
        D = decision(Row),
        Last = maps:get(N, Saved, undefined),
        case ekka_member_snapshot:compare(D, Last) of
            older -> {New, [N | Fix]};
            conflict ->
                logger:error("Conflicting member decisions: cluster=~p target=~p table=~p snapshot=~p",
                             [Id, N, D, Last]),
                {New, Fix};
            Order ->
                Updates = case Order of newer -> New#{N => D}; equal -> New end,
                case needs_repair(Mode, N, row_phase(Row), Schema, Offline) of
                    true -> {Updates, [N | Fix]};
                    false -> {Updates, Fix}
                end
        end
    end, {#{}, []}, Names),
    save_updates(Id, Updates),
    Results = [{N, ekka_removal_worker:reconcile(N)} || N <- Repairs],
    case [{N, R} || {N, R} <- Results, R =/= ok] of
        [] when Mode =:= startup ->
            Removed = [N || N <- Names, {removed, _} <- [local_decision(N)]],
            check_copies(Removed -- mnesia:system_info(running_db_nodes));
        [] -> ok;
        Errors -> {error, {member_repair_pending, Errors}}
    end.

%% A schema commit installs schema itself before the individual table definitions.
check_copies([]) -> ok;
check_copies(Removed) ->
    Copies = lists:usort(lists:append([mnesia:table_info(T, all_nodes) ++
                                      mnesia:table_info(T, active_replicas)
                                      || T <- mnesia:system_info(tables)])),
    case [N || N <- Removed, lists:member(N, Copies)] of
        [] -> ok;
        Stale -> {error, {stale_replicas, Stale}}
    end.

needs_repair(_, N, removed, Schema, Offline) ->
    erase({uncertain, N}),
    case lists:member(N, Schema) of
        true -> lists:member(N, Offline);
        false -> forget_removed(N), false
    end;
needs_repair(periodic, _, Phase, _, _) -> Phase =:= pending orelse Phase =:= pending_after_removal;
needs_repair(_, _, _, _, _) -> false.

forget_removed(N) ->
    try ekka_membership:lookup_member(N) of
        #member{status = down} -> gen_server:cast(ekka_membership, {reconcile_removed_member, N});
        _ -> ok
    catch error:badarg -> ok
    end.

save_updates(_, Updates) when map_size(Updates) =:= 0 -> ok;
save_updates(Id, Updates) ->
    case ekka_member_snapshot:observe(Id, Updates) of
        ok -> ok;
        {error, Reason} ->
            logger:error("Member snapshot update failed on ~p, will retry: ~p", [node(), Reason])
    end.

%% The per-name guard excludes genuine operations. A replaced replica can still
%% contain an old pending receipt that must not be inferred from today's schema.
repair_locked(Node) ->
    Id = mnesia:table_info(schema, cookie),
    case ekka_member_snapshot:read() of
        {ok, #{cluster_id := Id, joining := false, members := Saved}} ->
            case maps:find(Node, Saved) of
                error -> ok;
                {ok, D} -> repair_row(Node, Id, D)
            end;
        {error, _} = Error -> Error;
        _ -> {error, member_identity_unavailable}
    end.

repair_row(Node, Id, D) ->
    case lookup(Node) of
        unavailable -> {error, removal_table_unavailable};
        {ok, Row} when {Row#ekka_member_state.state, Row#ekka_member_state.generation} =:= D -> ok;
        _ ->
            transaction(fun() ->
                case {mnesia:table_info(schema, cookie), protocol(), mnesia:read(?MODULE, Node, write)} of
                    {Id, enabled, []} -> restore(#ekka_member_state{node = Node}, D);
                    {Id, enabled, [Current]} ->
                        case ekka_member_snapshot:compare(D, decision(Current)) of
                            newer -> restore(Current, D);
                            conflict -> mnesia:abort({conflicting_decisions, Node, D, decision(Current)});
                            _ -> ok
                        end;
                    _ -> mnesia:abort(cluster_view_changed)
                end
            end, 1)
    end.

restore(Row, {State, G}) ->
    replace_decision(Row, State, G).

replace_decision(#ekka_member_state{extra = Extra} = Row, State, G) ->
    mnesia:write(Row#ekka_member_state{state = State, generation = G, attempt = undefined,
                                      extra = maps:remove(cleaned_generation, Extra)}).

prepare_protocol() ->
    %% OTP 24 schema coordinators outlive their callers. Drain only the schema work on shutdown.
    Supervisor = whereis(ekka_cluster_sup),
    process_flag(trap_exit, true),
    try
        case boot() of
            ok -> maintain_protocol(protocol());
            Result -> Result
        end
    after
        process_flag(trap_exit, false),
        receive {'EXIT', Supervisor, Reason} -> exit(Reason) after 0 -> ok end
    end.

maintain_protocol(enabled) -> enabled;
maintain_protocol(legacy) ->
    Schema = lists:sort(mnesia:system_info(db_nodes)),
    Running = mnesia:system_info(running_db_nodes),
    Copies = mnesia:table_info(?MODULE, disc_copies),
    lists:foreach(fun(N) ->
        case mnesia:add_table_copy(?MODULE, N, disc_copies) of
            {atomic, ok} -> ok;
            {aborted, {already_exists, ?MODULE, N}} -> ok;
            {aborted, Reason} -> mnesia:abort({copy_failed, N, Reason})
        end
    end, [N || N <- Running -- Copies, lists:member(N, mnesia:table_info(schema, disc_copies))]),
    case capable() andalso ekka_member_snapshot:prepare(mnesia:table_info(schema, cookie)) of
        ok -> activate(Schema);
        false -> pending;
        Error -> Error
    end;
maintain_protocol(unavailable) -> pending.

capable() ->
    is_pid(whereis(ekka_removal_workers)) andalso ekka:callback(removal_lock) =/= undefined.

protocol_ready() ->
    local_ready() andalso capable() andalso
        case ekka_member_snapshot:read() of
            {ok, #{cluster_id := Id, joining := false, local_generation := 1, members := Prepared}} ->
                Id =:= mnesia:table_info(schema, cookie) andalso map_size(Prepared) =:= 0;
            _ -> false
        end.

activate(Schema) ->
    case missing_copies(Schema) of
        [] ->
            %% Keep the checked membership stable from the preparation probe through commit.
            %% One randomized retry breaks simultaneous lock attempts on the same maintenance tick.
            Check = fun() -> activate_locked(protocol(), Schema) end,
            case global:trans({?MODULE, self()}, Check, Schema, 1) of
                aborted -> pending;
                Result -> Result
            end;
        Missing -> {blocked, Missing}
    end.

activate_locked(legacy, Schema) ->
    case blockers(Schema) of
        [] -> commit_activation(Schema);
        Members -> {blocked, Members}
    end;
activate_locked(Mode, _) -> Mode.

legacy_operation(Nodes, Action) ->
    %% A new standalone node may be committing activation when its first join arrives.
    case global:trans({?MODULE, legacy}, Action, Nodes, 2) of
        aborted -> {error, cluster_view_changed};
        Result -> Result
    end.

commit_activation(Schema) ->
    case mnesia_schema:schema_transaction(fun() ->
        mnesia:write_lock_table(schema),
        mnesia:write_lock_table(?MODULE),
        case lists:sort(mnesia:system_info(db_nodes)) =:= Schema andalso
             missing_copies(Schema) =:= [] andalso protocol() =:= legacy andalso
             mnesia:first(?MODULE) =:= '$end_of_table' of
            true ->
                [mnesia:write(#ekka_member_state{node = N, state = active, generation = 1}) || N <- Schema],
                mnesia_schema:do_write_table_property(?MODULE, {protocol, enabled});
            false -> pending
        end
    end) of
        {atomic, ok} ->
            Id = mnesia:table_info(schema, cookie),
            logger:notice("Member protocol enabled: cluster=~p members=~p", [Id, Schema]),
            %% Only the coordinator that committed the transition notifies the application.
            case ekka:callback(membership_enabled) of
                {ok, Notify} -> spawn(fun() -> Notify(Id, Schema) end);
                undefined -> ok
            end,
            enabled;
        {atomic, pending} -> pending;
        {aborted, Reason} ->
            case protocol() of
                enabled -> enabled;
                Mode -> {error, {activation_failed, Reason, Mode}}
            end
    end.

blockers(Schema) ->
    Replies = erpc:multicall(Schema, ?MODULE, protocol_ready, [], 3000),
    [N || {N, Result} <- lists:zip(Schema, Replies), Result =/= {ok, true}].

missing_copies(Schema) ->
    lists:usort((Schema -- mnesia:table_info(?MODULE, disc_copies)) ++
                (Schema -- mnesia:table_info(?MODULE, active_replicas))).

protocol() ->
    try
        yes = mnesia:system_info(is_running),
        true = lists:member(node(), mnesia:system_info(running_db_nodes)),
        table_protocol()
    catch _:_ -> unavailable end.

table_protocol() ->
    try
        case lists:member({protocol, enabled}, mnesia:table_info(?MODULE, user_properties)) of
            true -> enabled;
            false -> legacy
        end
    catch
        exit:{aborted, {no_exists, ?MODULE, user_properties}} -> legacy;
        _:_ -> unavailable
    end.

%% A split can prevent the first table creation as well as activation.
%% Never consult another replica or prepare the identity during a report.
-spec legacy_identity() -> {ok, term()} | {error, atom()}.
legacy_identity() ->
    try
        true = is_pid(whereis(?MODULE)) andalso capable(),
        ok = ekka_member_admission:status(),
        true = lists:member(node(), mnesia_lib:val({current, db_nodes})),
        legacy = table_protocol(),
        Id = mnesia:table_info(schema, cookie),
        case ekka_member_snapshot:read() of
            {ok, #{joining := true}} -> {error, incomplete_join};
            {error, _} -> {error, membership_unavailable};
            Snapshot ->
                case fresh_source(legacy, Id, node(), Snapshot) andalso no_member_decisions() of
                    true -> {ok, Id};
                    false -> {error, conflicting_member_decisions}
                end
        end
    catch _:_ -> {error, unconfirmed_membership} end.

no_member_decisions() ->
    not lists:member(?MODULE, mnesia:system_info(tables)) orelse
        (local_ready() andalso ets:info(?MODULE, size) =:= 0).

%% Report the local replica and file separately. Neither proves what a peer persisted.
diagnostics(Target) ->
    Mode = protocol(),
    Snapshot = case ekka_member_snapshot:read() of
        {ok, #{members := Members} = S} ->
            (maps:remove(members, S))#{decision => maps:get(Target, Members, unknown)};
        Other -> Other
    end,
    #{observer => node(), target => Target, protocol => Mode,
      cluster_id => try mnesia:table_info(schema, cookie) catch exit:_ -> unknown end,
      activation_blockers => activation_blockers(Mode),
      maintenance => is_pid(whereis(?MODULE)),
      directory => ekka_mnesia:data_dir(), snapshot => Snapshot,
      table => local_record(Target), admission => ekka_member_admission:status()}.

activation_blockers(enabled) -> [];
activation_blockers(unavailable) -> unknown;
activation_blockers(legacy) ->
    %% A diagnostic must not reconnect a peer to check its readiness.
    try
        Offline = mnesia:table_info(schema, disc_copies) -- mnesia_lib:val({current, db_nodes}),
        Last = gen_server:call(?MODULE, activation_blockers, 1000),
        lists:usort(Offline ++ Last)
    catch exit:_ -> unknown
    end.

local_record(Target) ->
    case local_ready() andalso local_lookup(Target) of
        {ok, #ekka_member_state{attempt = Attempt, extra = Extra} = Row} ->
            Receipt = case Attempt of
                undefined -> none;
                {Ref, Result} -> #{coordinator => node(Ref), attempt => Ref, result => Result}
            end,
            #{decision => decision(Row), receipt => Receipt,
              cleaned_generation => maps:get(cleaned_generation, Extra, unknown)};
        missing -> missing;
        _ -> unavailable
    end.

lookup(Node) ->
    try checked_row(mnesia:dirty_read(?MODULE, Node))
    catch exit:{aborted, _} -> unavailable
    end.

local_lookup(Node) ->
    try checked_row(ets:lookup(?MODULE, Node))
    catch error:badarg -> unavailable
    end.

checked_row([Row]) ->
    case valid(Row) of
        true -> {ok, Row};
        false -> unavailable
    end;
checked_row([]) -> missing.

%% A local view is usable only if it agrees with the durable snapshot and
%% the current schema. Do not fall back to a remote table during a split.
-spec inventory() -> {ok, #{cluster_id := term(), members := map(), rejoining := [node()]}} | unconfirmed.
inventory() ->
    try
        enabled = protocol(),
        true = local_ready(),
        ok = ekka_member_admission:status(),
        Id = mnesia:table_info(schema, cookie),
        {ok, #{cluster_id := Id, joining := false, local_generation := Gen,
               members := Saved}} = ekka_member_snapshot:read(),
        {active, Gen} = maps:get(node(), Saved),
        true = map_size(Saved) =:= ets:info(?MODULE, size),
        Active = lists:sort([N || {N, {active, _}} <- maps:to_list(Saved)]),
        Active = lists:sort(ekka_mnesia:schema_nodes()),
        Rejoining = maps:fold(fun check_member/3, [], Saved),
        {ok, #{cluster_id => Id, members => Saved, rejoining => Rejoining}}
    catch _:_ -> unconfirmed end.

check_member(N, Decision, Acc) ->
    {ok, Row} = local_lookup(N),
    Decision = decision(Row),
    case Row of
        #ekka_member_state{attempt = {_, pending}} -> throw(pending);
        #ekka_member_state{state = active, generation = G} when G > 1 ->
            case cleanup_status(Row) of
                ready -> Acc;
                _ -> [N | Acc]
            end;
        _ -> Acc
    end.

local_decision(Node) ->
    case local_lookup(Node) of
        {ok, Row} -> decision(Row);
        _ -> undefined
    end.

rows() ->
    try mnesia:dirty_match_object(#ekka_member_state{_ = '_'}) of
        Rows -> checked_rows(Rows)
    catch exit:{aborted, Reason} -> {error, Reason}
    end.

checked_rows(Rows) ->
    case lists:all(fun valid/1, Rows) of
        true -> {ok, Rows};
        false -> {error, invalid_member_record}
    end.

valid(#ekka_member_state{node = N, state = State, generation = G, attempt = A, extra = Extra})
  when is_atom(N), (State =:= active orelse State =:= removed), is_integer(G), G > 0, is_map(Extra) ->
    case A of
        undefined -> true;
        {Ref, Result} when is_reference(Ref) ->
            Result =:= pending orelse Result =:= removed orelse Result =:= aborted;
        _ -> false
    end;
valid(_) -> false.

decision(undefined) -> undefined;
decision(#ekka_member_state{state = State, generation = G}) -> {State, G}.

phase(Node) ->
    case lookup(Node) of
        {ok, Row} -> row_phase(Row);
        missing -> none;
        unavailable -> unavailable
    end.

row_phase(undefined) -> none;
row_phase(#ekka_member_state{state = active, attempt = {_, pending}}) -> pending;
row_phase(#ekka_member_state{state = removed, attempt = {_, pending}}) -> pending_after_removal;
row_phase(#ekka_member_state{state = removed}) -> removed;
row_phase(#ekka_member_state{state = active}) -> none.

decisions() ->
    case rows() of
        {ok, Rows} ->
            {ok, [{?MODULE, N, Phase} || #ekka_member_state{node = N} = Row <- Rows,
                                        Phase <- [row_phase(Row)], Phase =/= none]};
        Error -> Error
    end.

member(Node) ->
    try
        yes = mnesia:system_info(is_running),
        Running = mnesia:system_info(running_db_nodes),
        Schema = mnesia:system_info(db_nodes),
        true = lists:member(node(), Running) andalso lists:member(node(), Schema),
        [] = Running -- Schema,
        yes = mnesia:system_info(is_running),
        lists:member(Node, Schema)
    catch _:_ -> unavailable
    end.

%% A singleton may be the last survivor of an unrelated cluster.
join_source(Target) ->
    case protocol() of
        unavailable ->
            case ekka_member_snapshot:inspect() of
                fresh -> {ok, missing};
                _ -> {error, unclean_join_source}
            end;
        Mode -> join_source(Mode, Target)
    end.

join_source(Mode, Target) ->
    Self = node(),
    Source = ekka_member_snapshot:read(),
    case {mnesia:system_info(db_nodes), mnesia:table_info(schema, cookie)} of
        {[Self], {_, Self} = Id} when Id =/= Target ->
            case fresh_source(Mode, Id, Self, Source) of
                true -> {ok, {standalone, Id, Source}};
                false -> {error, unclean_join_source}
            end;
        _ -> {error, unclean_join_source}
    end.

fresh_source(legacy, _, _, missing) -> true;
fresh_source(Mode, Id, Self, {ok, #{cluster_id := Id, local_generation := 1, joining := false,
                                   members := Saved}}) ->
    case Mode of
        legacy -> Saved =:= #{};
        enabled ->
            (Saved =:= #{} orelse Saved =:= #{Self => {active, 1}}) andalso
                rows() =:= {ok, [#ekka_member_state{node = Self, state = active, generation = 1}]}
    end;
fresh_source(_, _, _, _) -> false.

join_target(Node, Mode) ->
    Id = mnesia:table_info(schema, cookie),
    case {protocol(), member(Node)} of
        {legacy, false} -> {ok, Id, legacy};
        {enabled, Member} when is_boolean(Member) ->
            case ekka_removal_worker:admission(Node) of
                ok when Member -> {error, {existing_member, Node}};
                ok -> join_decision(Node, Mode, Id, lookup(Node));
                Error -> Error
            end;
        {_, true} -> {error, {existing_member, Node}};
        _ -> {error, cluster_view_unavailable}
    end.

join_decision(Node, _, _, {ok, #ekka_member_state{state = active}}) ->
    {error, {existing_member, Node}};
join_decision(Node, auto, _, {ok, #ekka_member_state{state = removed}}) ->
    {error, {explicit_join_required, Node}};
join_decision(_, _, _, unavailable) -> {error, removal_table_unavailable};
join_decision(Node, _, Id, Current) ->
    Previous = case Current of missing -> undefined; {ok, Row} -> decision(Row) end,
    case ekka_member_snapshot:read() of
        {ok, #{cluster_id := Id, joining := false, members := Saved}} ->
            case ekka_member_snapshot:compare(Previous, maps:get(Node, Saved, undefined)) of
                Order when Order =:= newer; Order =:= equal -> {ok, Id, Previous};
                _ -> {error, {member_repair_pending, Node}}
            end;
        _ -> {error, member_identity_unavailable}
    end.

commit_join(Joiner, Monitor, Id, Previous) ->
    Node = node(Joiner),
    try erpc:call(Node, ekka_mnesia, copy_complete, [Joiner, Monitor, Id], 5000) of
        true ->
            G = case Previous of undefined -> 1; {removed, Old} -> Old + 1 end,
            case transaction(fun() -> admit(Node, Id, Previous, G) end, 1) of
                ok ->
                    Saved = ekka_member_snapshot:observe(Id, #{Node => {active, G}}),
                    Level = case Saved of ok -> notice; _ -> error end,
                    logger:log(Level, "Member admission committed: cluster=~p target=~p generation=~p "
                               "coordinator=~p coordinator_snapshot=~p joining_identity=unknown",
                               [Id, Node, G, node(), Saved]),
                    case Saved of
                        ok -> {ok, G};
                        {error, Reason} -> {error, {join_committed_snapshot_failed, G, Reason}}
                    end;
                Error -> Error
            end;
        _ -> {error, join_copy_changed}
    catch
        Class:Reason -> {error, {join_copy_unavailable, Node, Class, Reason}}
    end.

admit(Node, Id, Previous, G) ->
    Rows = mnesia:read(?MODULE, Node, write),
    case {protocol(), mnesia:table_info(schema, cookie), member(Node),
          lists:member(Node, mnesia:table_info(?MODULE, active_replicas))} of
        {enabled, Id, true, true} -> ok;
        _ -> mnesia:abort(cluster_view_changed)
    end,
    Row = case {Previous, Rows} of
        {undefined, []} -> #ekka_member_state{node = Node};
        {{removed, Old}, [#ekka_member_state{state = removed, generation = Old,
                                             attempt = Attempt} = Current]}
          when Attempt =:= undefined; element(2, Attempt) =/= pending -> Current;
        _ -> mnesia:abort(join_decision_changed)
    end,
    replace_decision(Row, active, G).

removed_generation(Node) ->
    case lookup(Node) of
        {ok, #ekka_member_state{state = removed, generation = G} = Row} ->
            case row_phase(Row) =:= removed andalso confirmed(Row) of
                true -> G;
                false -> undefined
            end;
        _ -> undefined
    end.

confirmed(#ekka_member_state{node = Node, generation = G} = Row) ->
    case ekka_member_admission:current(Node) of
        {_, Grant, D} when Node =/= node(); Grant =:= G -> D =:= decision(Row);
        _ -> false
    end.

cleanup(Node) ->
    case lookup(Node) of
        {ok, Row} -> cleanup_status(Row);
        Reason -> {error, Reason}
    end.

cleanup_status(#ekka_member_state{attempt = {_, pending}}) -> {error, pending};
cleanup_status(#ekka_member_state{state = active, generation = G, extra = Extra} = Row) ->
    case confirmed(Row) of
        false -> {error, member_decision_unconfirmed};
        true when G =:= 1; map_get(cleaned_generation, Extra) =:= G -> ready;
        true -> {required, G}
    end;
cleanup_status(_) -> {error, removed}.

confirm_cleanup(G) ->
    transaction(fun() ->
        case {protocol(), member(node()), mnesia:read(?MODULE, node(), write)} of
            {enabled, true, [#ekka_member_state{state = active, generation = G, attempt = Attempt,
                                                extra = Extra} = Row]}
              when Attempt =:= undefined; element(2, Attempt) =/= pending ->
                case confirmed(Row) of
                    true -> mnesia:write(Row#ekka_member_state{extra = Extra#{cleaned_generation => G}});
                    false -> mnesia:abort(member_generation_changed)
                end;
            _ -> mnesia:abort(member_generation_changed)
        end
    end).

register_pending(Node, Mode) ->
    transaction(fun() ->
        mnesia:write_lock_table(?MODULE),
        case protocol() of
            enabled -> ok;
            _ -> mnesia:abort(removal_protocol_unavailable)
        end,
        case {member(Node), mnesia:read(?MODULE, Node)} of
            {_, [#ekka_member_state{attempt = {_, pending}}]} ->
                mnesia:abort(previous_removal_pending);
            {true, Rows} ->
                Active = mnesia:table_info(?MODULE, active_replicas),
                Pending = mnesia:select(?MODULE, [
                    {#ekka_member_state{node = '$1', attempt = {'_', pending}, _ = '_'}, [], ['$1']}
                ]),
                case has_retained_copy(retained_members(Node, Pending), Active) of
                    true ->
                        case lists:member(node(), Pending) of
                            true -> mnesia:abort(coordinator_leaving);
                            false -> write_intent(Node, Rows, Mode)
                        end;
                    false -> mnesia:abort(no_retained_disc_copy)
                end;
            {false, _} -> mnesia:abort(node_not_in_cluster);
            {unavailable, _} -> mnesia:abort(cluster_view_unavailable)
        end
    end).

write_intent(_, [#ekka_member_state{state = removed}], keep_removed) -> ok;
write_intent(_, [Row], Ref) when is_reference(Ref) ->
    case valid(Row) of
        true -> mnesia:write(Row#ekka_member_state{attempt = {Ref, pending}});
        false -> mnesia:abort(invalid_member_record)
    end;
write_intent(_, _, _) -> mnesia:abort(removal_state_changed).

pending(Node) ->
    case lookup(Node) of
        {ok, #ekka_member_state{attempt = {Ref, pending}}} -> {ok, Ref};
        _ -> unknown
    end.

pending_initiator(Node) ->
    case pending(Node) of
        {ok, Ref} -> node(Ref);
        _ -> unknown
    end.

attempt_result(Node, Ref, Cookie) ->
    case receipt(Node, Ref, Cookie) of
        {Result, _} -> Result;
        unknown -> unknown
    end.

receipt(Node, Ref, Cookie) ->
    try mnesia:table_info(schema, cookie) of
        Cookie ->
            case lookup(Node) of
                {ok, #ekka_member_state{attempt = {Ref, Result}} = Row} -> {Result, decision(Row)};
                _ -> unknown
            end;
        _ -> unknown
    catch exit:{aborted, _} -> unknown
    end.

ensure_retained_copy(Node) ->
    try
        case decisions() of
            {ok, Rows} ->
                Pending = [N || {?MODULE, N, Phase} <- Rows,
                             Phase =:= pending orelse Phase =:= pending_after_removal],
                Members = retained_members(Node, Pending),
                Active = mnesia:table_info(?MODULE, active_replicas),
                case Active =/= [] andalso
                     (has_retained_copy(Members, Active) orelse add_retained_copy(Members)) of
                    true -> ok;
                    false -> {error, no_retained_disc_copy}
                end;
            {error, _} -> {error, no_retained_disc_copy}
        end
    catch
        exit:{aborted, _} -> {error, no_retained_disc_copy}
    end.

retained_members(Node, Pending) ->
    Running = mnesia:system_info(running_db_nodes),
    [N || N <- mnesia:system_info(db_nodes) -- [Node | Pending], lists:member(N, Running)].

has_retained_copy(Members, Active) ->
    Disk = mnesia:table_info(?MODULE, disc_copies),
    lists:any(fun(N) -> lists:member(N, Active) andalso lists:member(N, Disk) end, Members).

add_retained_copy(Members) ->
    DiskSchema = mnesia:table_info(schema, disc_copies),
    Assigned = mnesia:table_info(?MODULE, all_nodes),
    Candidates = [N || N <- Members -- Assigned, lists:member(N, DiskSchema)],
    lists:any(fun(N) ->
        case mnesia:add_table_copy(?MODULE, N, disc_copies) of
            {atomic, ok} -> true;
            {aborted, {already_exists, ?MODULE, N}} ->
                has_retained_copy([N], mnesia:table_info(?MODULE, active_replicas));
            {aborted, _} -> false
        end
    end, Candidates).

finish(Node, Outcome) ->
    case pending(Node) of
        {ok, Ref} -> finish(Node, Ref, Outcome);
        unknown -> {error, removal_state_changed}
    end.

finish(Node, Ref, Outcome) ->
    Attempts = case Outcome of removed -> 1; _ -> infinity end,
    transaction(fun() ->
        case mnesia:read(?MODULE, Node, write) of
            [#ekka_member_state{attempt = {Ref, pending}} = Row] ->
                finish_attempt(Row, Ref, Outcome, member(Node));
            _ -> mnesia:abort(removal_state_changed)
        end
    end, Attempts).

finish_attempt(#ekka_member_state{state = State, generation = G} = Row, Ref, Outcome, Member)
  when Outcome =:= schema_committed; Outcome =:= removed, Member =:= false ->
    Generation = case State of active -> G + 1; removed -> G end,
    mnesia:write(Row#ekka_member_state{state = removed, generation = Generation,
                                      attempt = {Ref, removed}});
finish_attempt(#ekka_member_state{state = State} = Row, Ref, {aborted, Previous}, true)
  when State =:= active, Previous =:= none; State =:= removed, Previous =:= removed ->
    mnesia:write(Row#ekka_member_state{attempt = {Ref, aborted}});
finish_attempt(_, _, _, _) ->
    mnesia:abort(removal_state_changed).

transaction(Fun) ->
    transaction(Fun, infinity).

transaction(Fun, Attempts) ->
    case mnesia:sync_transaction(Fun, [], Attempts) of
        {atomic, ok} -> ok;
        {aborted, Reason} -> {error, Reason}
    end.

with_lock(Node, Fun) ->
    Nodes = lists:usort(ekka_mnesia:running_nodes()),
    case lists:member(node(), Nodes) of
        false -> {error, cluster_view_unavailable};
        true ->
            Verify = fun() ->
                case lists:usort(ekka_mnesia:running_nodes()) of
                    Nodes -> Fun();
                    _ -> {error, cluster_view_changed}
                end
            end,
            case ekka:callback(removal_lock) of
                {ok, Lock} -> Lock(Node, self(), Nodes, Verify);
                undefined -> {error, removal_guard_unavailable}
            end
    end.
