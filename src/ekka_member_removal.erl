-module(ekka_member_removal).
-behaviour(gen_server).

-boot_mnesia({boot, []}).
-copy_mnesia({copy, []}).

-export([boot/0, copy/0, local_ready/0, protocol_ready/0, start_link/0, ensure_started/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-export([protocol/0, phase/1, decisions/0, register_pending/2, finish/2, member/1, with_lock/2]).
-export([ensure_retained_copy/1, attempt_result/3, pending_initiator/1]).

-include("ekka.hrl").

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
        {error, Reason} -> logger:error("Ekka could not prepare member removal table: ~p", [Reason]);
        _ -> ok
    end,
    {noreply, erlang:send_after(?RETRY_MS, self(), reconcile)};
handle_info({mnesia_table_event, {write, {?MODULE, Node, removed}, _}}, State) ->
    reconcile(Node, removed),
    {noreply, State};
handle_info({mnesia_table_event, {delete, {?MODULE, Node}, _}}, State) ->
    erase({uncertain, Node}),
    {noreply, State};
handle_info(_, State) ->
    {noreply, State}.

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
                    {attributes, [node, phase]}, {disc_copies, [Self]}]),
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
        {set, ?MODULE, [node, phase], false} ->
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
                case decisions() of
                    {ok, Rows} -> lists:foreach(fun({?MODULE, N, Phase}) -> reconcile(N, Phase) end, Rows);
                    Error -> Error
                end;
            Result -> Result
        end
    catch exit:{aborted, Reason} -> {error, Reason}
    end.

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
    case all_ready(Schema) of
        true ->
            %% Serialize the final membership check with schema additions and removals.
            case mnesia_schema:schema_transaction(fun() ->
                mnesia:write_lock_table(schema),
                case lists:sort(mnesia:system_info(db_nodes)) =:= Schema andalso
                     covered(Schema) andalso protocol() =:= legacy of
                    true -> mnesia_schema:do_write_table_property(?MODULE, {protocol, enabled});
                    false -> ok
                end
            end) of
                {atomic, ok} -> ok;
                {aborted, Reason} -> {error, Reason}
            end;
        false -> pending
    end;
maintain_protocol(unavailable) -> pending.

protocol_ready() ->
    local_ready() andalso is_pid(whereis(ekka_removal_workers)) andalso
        ekka:callback(removal_lock) =/= undefined.

all_ready([]) -> false;
all_ready(Schema) ->
    covered(Schema) andalso
        case rpc:multicall(Schema, ?MODULE, protocol_ready, [], 3000) of
            {Replies, []} -> lists:all(fun(Ready) -> Ready =:= true end, Replies);
            _ -> false
        end.

covered(Schema) ->
    Schema -- mnesia:table_info(?MODULE, disc_copies) =:= [] andalso
        Schema -- mnesia:table_info(?MODULE, active_replicas) =:= [].

protocol() ->
    try
        yes = mnesia:system_info(is_running),
        true = lists:member(node(), mnesia:system_info(running_db_nodes)),
        case lists:member({protocol, enabled}, mnesia:table_info(?MODULE, user_properties)) of
            true -> enabled;
            false -> legacy
        end
    catch
        exit:{aborted, {no_exists, ?MODULE, user_properties}} -> legacy;
        _:_ -> unavailable
    end.

phase(Node) ->
    try mnesia:dirty_read(?MODULE, Node) of
        [{?MODULE, Node, Phase}] -> Phase;
        [] -> none
    catch exit:{aborted, _} -> unavailable
    end.

decisions() ->
    try {ok, mnesia:dirty_select(?MODULE, [{{?MODULE, '$1', '_'}, [{is_atom, '$1'}], ['$_']}])}
    catch exit:{aborted, Reason} -> {error, Reason}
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

register_pending(Node, Mode) ->
    transaction(fun() ->
        mnesia:write_lock_table(?MODULE),
        case protocol() of
            enabled -> ok;
            _ -> mnesia:abort(removal_protocol_unavailable)
        end,
        case {member(Node), mnesia:read(?MODULE, Node)} of
            {_, [{?MODULE, Node, Phase}]} when Phase =:= pending; Phase =:= pending_after_removal ->
                mnesia:abort(previous_removal_pending);
            {true, Rows} ->
                Active = mnesia:table_info(?MODULE, active_replicas),
                Pending = mnesia:select(?MODULE, [
                    {{?MODULE, '$1', pending}, [], ['$1']},
                    {{?MODULE, '$1', pending_after_removal}, [], ['$1']}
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

write_intent(Node, [{?MODULE, Node, removed}], keep_removed) -> ok;
write_intent(Node, Rows, Attempt) when is_reference(Attempt) ->
    Phase = case Rows of
        [] -> pending;
        [{?MODULE, Node, removed}] -> pending_after_removal
    end,
    mnesia:write({?MODULE, {attempt, Node}, {Attempt, pending}}),
    mnesia:write({?MODULE, Node, Phase});
write_intent(_, _, _) -> mnesia:abort(removal_state_changed).

%% Phase rows also feed broker subscribers. Keep one recovery receipt per target.
pending_initiator(Node) ->
    case phase({attempt, Node}) of
        {Attempt, pending} when is_reference(Attempt) -> node(Attempt);
        _ -> unknown
    end.

attempt_result(Node, Attempt, Cookie) ->
    case mnesia:table_info(schema, cookie) of
        Cookie ->
            case mnesia:dirty_read(?MODULE, {attempt, Node}) of
                [{?MODULE, _, {Attempt, Result}}] -> Result;
                _ -> unknown
            end;
        _ -> unknown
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
    %% An unconfirmed decision will be reconciled again on the next pass.
    Attempts = case Outcome of removed -> 1; _ -> infinity end,
    transaction(fun() ->
        case {mnesia:read(?MODULE, Node, write), member(Node), Outcome} of
            %% A later schema merge cannot undo a confirmed deletion.
            {[{?MODULE, Node, Phase}], _, schema_committed}
                when Phase =:= pending; Phase =:= pending_after_removal ->
                mnesia:write({?MODULE, Node, removed});
            {[{?MODULE, Node, Phase}], false, removed}
                when Phase =:= pending; Phase =:= pending_after_removal ->
                mnesia:write({?MODULE, Node, removed});
            {[{?MODULE, Node, pending}], true, {aborted, none}} -> mnesia:delete({?MODULE, Node});
            {[{?MODULE, Node, pending_after_removal}], true, {aborted, removed}} ->
                mnesia:write({?MODULE, Node, removed});
            {[{?MODULE, Node, removed}], true, rejoined} when Node =:= node() -> mnesia:delete({?MODULE, Node});
            _ -> mnesia:abort(removal_state_changed)
        end,
        finish_attempt(Node, Outcome)
    end, Attempts).

finish_attempt(Node, rejoined) ->
    mnesia:delete({?MODULE, {attempt, Node}});
finish_attempt(Node, Outcome) ->
    Key = {attempt, Node},
    [{?MODULE, Key, {Attempt, pending}}] = mnesia:read(?MODULE, Key, write),
    Result = case Outcome of
        {aborted, _} -> aborted;
        _ -> removed
    end,
    mnesia:write({?MODULE, Key, {Attempt, Result}}).

transaction(Fun) ->
    transaction(Fun, infinity).

transaction(Fun, Attempts) ->
    case mnesia:sync_transaction(Fun, [], Attempts) of
        {atomic, ok} -> ok;
        {aborted, Reason} -> {error, Reason}
    end.

reconcile(Node, Phase) when Phase =:= pending; Phase =:= pending_after_removal ->
    ekka_removal_worker:reconcile(Node);
reconcile(Node, removed) ->
    erase({uncertain, Node}),
    case member(Node) of
        true -> ok;
        false ->
            try ekka_membership:lookup_member(Node) of
                #member{status = down} ->
                    gen_server:cast(ekka_membership, {reconcile_removed_member, Node});
                _ -> ok
            catch error:badarg -> ok
            end;
        unavailable -> ok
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
