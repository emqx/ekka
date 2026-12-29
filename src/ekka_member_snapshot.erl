-module(ekka_member_snapshot).

-export([read/0, inspect/0, prepare/1, observe/2, compare/2, load/0, cached/0]).
-export([begin_join/2, complete_join/2, before_delete/0, prepare_cleanup/0, after_delete/0, after_delete/1]).

-define(SNAPSHOT, "ekka_member_snapshot").
-define(TEMP, "ekka_member_snapshot.tmp").

path(Name) ->
    filename:join(ekka_mnesia:data_dir(), Name).

%% Heartbeats use the last successfully installed snapshot. Startup always reads disk.
cached() -> persistent_term:get(?MODULE, missing).

load() ->
    locked(fun() ->
        Result = read(),
        remember(Result),
        Result
    end).

remember(Result) ->
    case cached() of
        Result -> ok;
        _ -> persistent_term:put(?MODULE, Result)
    end.

read() ->
    Path = path(?SNAPSHOT),
    case file:read_file(Path) of
        {ok, Bytes} ->
            case decode(Bytes) of
                {ok, Snapshot} -> {ok, Snapshot};
                {error, Reason} -> {error, {invalid_snapshot, Path, Reason}}
            end;
        {error, enoent} -> missing;
        {error, Reason} -> {error, {read_snapshot, Path, Reason}}
    end.

decode(<<"EKMS", 1, Checksum:32, Payload/binary>>) ->
    case erlang:crc32(Payload) of
        Checksum ->
            %% A stopped database may be the only source of historical node atoms.
            try binary_to_term(Payload, [used]) of
                {Snapshot, Size} when Size =:= byte_size(Payload) -> validate(Snapshot);
                _ -> {error, trailing_data}
            catch error:badarg -> {error, invalid_payload}
            end;
        _ -> {error, checksum_mismatch}
    end;
decode(<<"EKMS", V, _/binary>>) when V =/= 1 -> {error, {unsupported_version, V}};
decode(_) -> {error, invalid_header}.

validate(#{cluster_id := {{Time, Id, Version}, Creator}, node := N, local_generation := G,
           joining := Joining, members := Members} = Snapshot)
  when map_size(Snapshot) =:= 5, is_atom(Creator), is_integer(Time), is_integer(Id),
       is_integer(Version), is_boolean(Joining), is_map(Members),
       (is_integer(G) andalso G > 0) orelse (Joining andalso G =:= undefined) ->
    case N =:= node() of
        false -> {error, {wrong_node, N, node()}};
        true ->
            case maps:fold(fun valid_decision/3, true, Members) of
                true -> {ok, Snapshot};
                false -> {error, invalid_decisions}
            end
    end;
validate(_) -> {error, invalid_identity}.

valid_decision(N, {State, G}, true) when is_atom(N), is_integer(G), G > 0 ->
    State =:= active orelse State =:= removed;
valid_decision(_, _, _) -> false.

inspect() ->
    case files() of
        {ok, Files} -> classify(read(), Files);
        Error -> Error
    end.

files() ->
    Dir = ekka_mnesia:data_dir(),
    case file:list_dir(Dir) of
        {ok, Files} -> {ok, Files -- [?SNAPSHOT]};
        {error, enoent} -> {ok, []};
        {error, Reason} -> {error, {list_directory, Dir, Reason}}
    end.

classify({error, _} = Error, _) -> Error;
classify({ok, #{joining := true}}, _) -> {error, {incomplete_join, path(?SNAPSHOT)}};
classify(missing, []) -> fresh;
classify(missing, [?TEMP]) -> {error, {orphan_snapshot, path(?TEMP)}};
classify(Result, Files) ->
    case lists:any(fun(F) -> lists:member(F, Files) end, ["schema.DAT", "schema.DMP", "FALLBACK.BUP"]) of
        true when Result =:= missing -> legacy;
        true -> Result;
        false when Result =:= missing -> {error, {incomplete_database, ekka_mnesia:data_dir()}};
        false -> {error, {orphan_snapshot, path(?SNAPSHOT)}}
    end.

%% Preflight runs before shutdown. Under the schema lock, the application
%% rechecks its data and declares the directory it can remove after deletion.
before_delete() ->
    case ekka:callback(schema_cleanup) of
        undefined -> ok;
        {ok, Cleanup} -> run_cleanup(Cleanup, preflight)
    end.

prepare_cleanup() ->
    case ekka:callback(schema_cleanup) of
        undefined -> {ok, none};
        {ok, Cleanup} -> run_cleanup(Cleanup, before_delete)
    end.

run_cleanup(Cleanup, Phase) ->
    try Cleanup(Phase, ekka_mnesia:data_dir()) of
        ok when Phase =/= before_delete -> ok;
        {ok, Name} when Phase =:= before_delete, is_list(Name), Name =/= [] ->
            {ok, {Name, Cleanup}};
        {error, _} = Error -> Error;
        Other -> {error, {invalid_cleanup_result, Phase, Other}}
    catch
        Class:Reason -> {error, {schema_cleanup_failed, Phase, Class, Reason}}
    end.

after_delete() ->
    after_delete(none).

after_delete(Cleanup) ->
    locked(fun() ->
        case files() of
            {ok, Remaining} -> finish_delete(Remaining, read(), Cleanup);
            Error -> Error
        end
    end).

%% OTP may return ok even if a schema file could not be removed. Keep the
%% application's evidence until only its declared directory remains.
finish_delete([Name], Snapshot, {Name, Cleanup}) ->
    cleanup_directory(Cleanup, Snapshot);
finish_delete(Files, {ok, #{joining := false}} = Snapshot, {Name, Cleanup})
  when Files =:= [?TEMP, Name]; Files =:= [Name, ?TEMP] ->
    cleanup_directory(Cleanup, Snapshot);
finish_delete(Remaining, Snapshot, _) ->
    after_delete(Remaining, Snapshot).

cleanup_directory(Cleanup, Snapshot) ->
    case run_cleanup(Cleanup, after_delete) of
        ok ->
            case files() of
                {ok, Remaining} -> after_delete(Remaining, Snapshot);
                Error -> Error
            end;
        Error -> Error
    end.

after_delete([], {ok, #{joining := true}}) -> ok;
after_delete([], {ok, _}) -> delete();
after_delete([], missing) -> remember(missing);
after_delete([], Error) -> Error;
after_delete([?TEMP], {ok, #{joining := false}}) ->
    %% Stopping the membership service can interrupt a write before rename.
    Temp = path(?TEMP),
    case file:delete(Temp) of
        ok -> delete();
        {error, Reason} -> {error, {delete_snapshot, Temp, Reason}}
    end;
after_delete(Remaining, _) ->
    {error, {incomplete_delete, ekka_mnesia:data_dir(), lists:sort(Remaining)}}.

delete() ->
    Path = path(?SNAPSHOT),
    case file:delete(Path) of
        ok -> remember(missing);
        {error, Reason} -> {error, {delete_snapshot, Path, Reason}}
    end.

new(Cluster, G, Joining, Decisions) ->
    #{cluster_id => Cluster, node => node(), local_generation => G,
      joining => Joining, members => Decisions}.

prepare(Cluster) ->
    update(fun
        (missing) -> new(Cluster, 1, false, #{});
        ({ok, #{cluster_id := C, joining := false, local_generation := 1,
                members := Members} = S}) when C =:= Cluster, map_size(Members) =:= 0 -> S;
        (_) -> {error, incompatible_preparation}
    end).

begin_join(missing, Target) ->
    begin_join({standalone, undefined, missing}, Target);
begin_join({standalone, Id, Source}, Target) ->
    %% Initial preparation or the first local observation may finish during prepare(join).
    update(fun
        (Current) when Current =:= Source -> new(Target, undefined, true, #{});
        ({ok, #{cluster_id := C, local_generation := 1, joining := false, members := Saved}})
          when C =:= Id, C =/= Target, (Saved =:= #{} orelse Saved =:= #{node() => {active, 1}}) ->
            new(Target, undefined, true, #{});
        (_) -> {error, join_source_changed}
    end).

complete_join(Cluster, Grant) ->
    update(fun
        ({ok, #{cluster_id := C, joining := true, local_generation := undefined}})
          when C =:= Cluster, Grant =:= legacy -> delete;
        ({ok, #{cluster_id := C, joining := true, local_generation := undefined}})
          when C =:= Cluster, is_integer(Grant), Grant > 0 ->
            new(Cluster, Grant, false, #{node() => {active, Grant}});
        (_) -> {error, join_marker_changed}
    end).

observe(Cluster, Decisions) ->
    update(fun
        ({ok, #{cluster_id := C, joining := false, members := Members} = S}) when C =:= Cluster ->
            case maps:fold(fun merge/3, Members, Decisions) of
                {error, _} = Error -> Error;
                Merged -> S#{members := Merged}
            end;
        ({ok, #{joining := true}}) -> {error, incomplete_join};
        ({ok, _}) -> {error, wrong_cluster};
        (missing) -> {error, missing_identity}
    end).

merge(_, _, {error, _} = Error) -> Error;
merge(Node, Decision, Members) ->
    case compare(Decision, maps:get(Node, Members, undefined)) of
        newer -> Members#{Node => Decision};
        conflict -> {error, {conflicting_decisions, Node, Decision, maps:get(Node, Members)}};
        _ -> Members
    end.

compare(D, D) -> equal;
compare(undefined, _) -> older;
compare(_, undefined) -> newer;
compare({_, G}, {_, Prev}) when G > Prev -> newer;
compare({_, G}, {_, Prev}) when G < Prev -> older;
compare(_, _) -> conflict.

%% The same local serialization is available before the supervision tree starts.
locked(Fun) ->
    global:trans({?MODULE, self()}, Fun, [node()]).

update(Fun) ->
    locked(fun() ->
        case read() of
            {error, _} = Error -> Error;
            Current ->
                case Fun(Current) of
                    {error, _} = Error -> Error;
                    delete -> delete();
                    Same when {ok, Same} =:= Current -> remember(Current);
                    New -> write(New)
                end
        end
    end).

write(Snapshot) ->
    case validate(Snapshot) of
        {ok, _} ->
            Payload = term_to_binary(Snapshot),
            Bytes = <<"EKMS", 1, (erlang:crc32(Payload)):32, Payload/binary>>,
            Temp = path(?TEMP),
            case write_file(Temp, Bytes) of
                ok -> replace(Temp, Snapshot);
                Error -> Error
            end;
        Error -> Error
    end.

write_file(Path, Bytes) ->
    case file:open(Path, [raw, binary, write]) of
        {ok, File} ->
            {Stage, Write} = case file:write(File, Bytes) of
                ok -> {sync_snapshot, file:sync(File)};
                Error -> {write_snapshot, Error}
            end,
            case {Write, file:close(File)} of
                {ok, ok} -> ok;
                {{error, Reason}, _} -> failure(Stage, Path, Reason);
                {_, {error, Reason}} -> failure(close_snapshot, Path, Reason)
            end;
        {error, Reason} -> {error, {open_snapshot, Path, Reason}}
    end.

replace(Temp, Snapshot) ->
    case file:rename(Temp, path(?SNAPSHOT)) of
        ok -> remember({ok, Snapshot});
        {error, Reason} -> failure(rename_snapshot, Temp, Reason)
    end.

failure(Stage, Temp, Reason) ->
    _ = file:delete(Temp),
    {error, {Stage, Temp, Reason}}.
