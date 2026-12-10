%%% @doc A library of common functions for building devices that interact with 
%%% the `~process@1.0` meta-device structure.
-module(lib_process).
-include("include/hb.hrl").
-export([
    as_process/2,
    run_as/4,
    process_id/3,
    cache_opts/1,
    execution_opts/1,
    cache_control/2,
    normalize_cache_control/1,
    only_if_cached/2,
    scoped_opts/1,
    set_results/3,
    ensure_process_key/2,
    default_device/3,
    is_pushed/2,
    get_key/3,
    set_keys/3,
    normalize_changed/3,
    schedule_hook/4
]).

%% @doc Returns the process ID of the current process.
%%
%% Reading the definition with `hb_ao:get/3' resolves the whole state to
%% return one key of it (`get_key/3'), and a slot asks for the ID several
%% times. When the state's literal `process' key is the very definition whose
%% ID was resolved last, that ID is the answer: a key that `message@1.0' serves
%% resolves to its value normalised, and normalising a value that is already
%% the result of a normalisation returns it unchanged.
process_id(Base, Req, Opts) ->
    case last_process_id(Base, Req, Opts) of
        {ok, LastID} -> LastID;
        not_found -> resolved_process_id(Base, Req, Opts)
    end.

last_process_id(Base = #{ <<"process">> := Process }, Req, Opts) when is_map(Req) ->
    Spec = hb_util:atom(maps:get(<<"commitments">>, Req, <<"signed">>)),
    case get(lib_process_last_id) of
        {Process, Spec, LastID} ->
            case message_key(Base, <<"process">>, Opts) of
                true -> {ok, LastID};
                false -> not_found
            end;
        _ -> not_found
    end;
last_process_id(_Base, _Req, _Opts) ->
    not_found.

resolved_process_id(Base, Req, Opts) ->
    case hb_ao:get(<<"process">>, Base, Opts#{ <<"hashpath">> => ignore }) of
        not_found ->
            process_id(ensure_process_key(Base, Opts), Req, Opts);
        Process ->
            Spec = hb_util:atom(maps:get(<<"commitments">>, Req, <<"signed">>)),
            case get(lib_process_last_id) of
                {Process, Spec, LastID} -> LastID;
                _ ->
                    ID = shared_process_id(Process, Spec, Opts),
                    put(lib_process_last_id, {Process, Spec, ID}),
                    ID
            end
    end.

%% A process worker asks for the ID of the same definition several times a
%% slot, and the definition carries its whole module (hundreds of KB): hashing
%% it for the shared key below was 14% of a busy worker on prod. The last
%% answer is kept in the asking process and matched by exact term equality, so
%% a different definition never matches it.
shared_process_id(Process, Spec, Opts) ->
    Key = {crypto:hash(sha256, term_to_binary(Process)), Spec},
    case cached_id(Key) of
        {ok, ID} -> ID;
        not_found ->
            ID = verified_id(Process, Spec, Opts),
            cache_id(Key, ID),
            ID
    end.

%% @doc Verify a process definition and return its ID. Every `now' read, every
%% compute and every scheduler call asks for the process ID, and verifying the
%% definition -- an RSA-PSS check over the whole message, including its module
%% -- was the largest single cost in a busy process worker after Lua itself.
%% The result depends only on the message, so it is cached by the message's
%% exact serialized form: a different (tampered) definition is a different key
%% and is verified again.
verified_id(Process, Spec, Opts) ->
    Signers = hb_message:signers(Process, Opts),
    case {verified_definition_tree(Process, Opts), Signers} of
        {false, _} ->
            ?event({process_not_verified, {process, Process}}),
            throw({process_not_verified, Process});
        {true, []} ->
            ?event({process_has_no_signers, {process, Process}}),
            throw({process_has_no_signers, Process});
        {true, _} ->
            hb_message:id(Process, Spec, Opts)
    end.

%% @doc A parent signature may bind a child's signed ID rather than its bytes.
%% Materialized children must therefore verify independently before their code
%% or authority values are used as part of a process definition.
verified_definition_tree(Message, Opts) when is_map(Message) ->
    Own = case hb_maps:get(<<"commitments">>, Message, #{}, Opts) of
        Commitments when is_map(Commitments) ->
            map_size(Commitments) =:= 0 orelse hb_message:verify(Message, all, Opts);
        _ -> false
    end,
    Own andalso lists:all(fun({Key, Value}) ->
        Key =:= <<"commitments">> orelse hb_private:is_private(Key)
            orelse verified_definition_tree(Value, Opts)
    end, maps:to_list(Message));
verified_definition_tree(Values, Opts) when is_list(Values) ->
    lists:all(fun(Value) -> verified_definition_tree(Value, Opts) end, Values);
verified_definition_tree(_Value, _Opts) -> true.

-define(PROCESS_IDS, lib_process_verified_ids).
-define(PROCESS_IDS_MAX, 10000).

cached_id(Key) ->
    try ets:lookup(?PROCESS_IDS, Key) of
        [{Key, ID}] -> {ok, ID};
        [] -> not_found
    catch error:badarg -> not_found
    end.

cache_id(Key, ID) ->
    ensure_ids_table(),
    try
        case ets:info(?PROCESS_IDS, size) of
            Size when Size >= ?PROCESS_IDS_MAX -> ets:delete_all_objects(?PROCESS_IDS);
            _ -> ok
        end,
        ets:insert(?PROCESS_IDS, {Key, ID})
    catch error:badarg -> ok
    end,
    ok.

%% @doc The table is owned by a process that never exits: a table dies with its
%% owner, and the first caller is usually a short-lived request.
ensure_ids_table() ->
    case ets:whereis(?PROCESS_IDS) of
        undefined ->
            Parent = self(),
            Ref = make_ref(),
            {Owner, Mon} =
                spawn_monitor(
                    fun() ->
                        try ets:new(?PROCESS_IDS, [named_table, public, set, {read_concurrency, true}]) of
                            _ ->
                                Parent ! {Ref, created},
                                receive after infinity -> ok end
                        catch error:badarg -> Parent ! {Ref, exists}
                        end
                    end
                ),
            receive
                {Ref, _} -> ok;
                {'DOWN', Mon, process, Owner, _} -> ok
            after 5000 -> ok
            end,
            erlang:demonitor(Mon, [flush]),
            ok;
        _ -> ok
    end.

%% @doc Merge the process store with the main store. Used before reading
%% from or writing to a process cache.
cache_opts(Opts) ->
    Opts#{
        <<"store">> =>
            hb_opts:get(
                process_store,
                hb_opts:get(store, no_viable_store, Opts),
                Opts
            )
    }.

%% @doc Read and write process execution artifacts through `process-store',
%% while retaining the general store chain as a read fallback.
execution_opts(Opts) ->
    Opts#{
        <<"store">> =>
            store_list(hb_opts:get(process_store, [], Opts)) ++
            store_list(hb_opts:get(store, [], Opts))
    }.

store_list(Store) when is_map(Store) -> [Store];
store_list(Stores) -> Stores.

%% @doc Apply the process cache store and configured store scope to opts.
scoped_opts(RawOpts) ->
    CacheOpts = cache_opts(RawOpts),
    Scope = hb_opts:get(process_cache_scope, local, CacheOpts),
    % Normalize the selected store descriptor to a list of stores.
    UnscopedStore =
        case hb_opts:get(store, no_viable_store, CacheOpts) of
            StoreMsg when is_map(StoreMsg) -> [StoreMsg];
            Other -> Other
        end,
    % Apply the scope to the process store and update the options message.
    CacheOpts#{ <<"store">> => hb_store:scope(UnscopedStore, Scope) }.

%% @doc Return the effective cache-control directives from a request, falling
%% back to the node options when the request does not specify them.
cache_control(Req, Opts) when is_map(Req) ->
    normalize_cache_control(
        hb_maps:get(
            <<"cache-control">>,
            Req,
            hb_opts:get(cache_control, [], Opts),
            Opts
        )
    );
cache_control(_Req, Opts) ->
    normalize_cache_control(hb_opts:get(cache_control, [], Opts)).

%% @doc Normalize cache-control values to the binary directive form used by
%% process devices.
normalize_cache_control(CC) when is_list(CC) ->
    lists:map(fun hb_ao:normalize_key/1, CC);
normalize_cache_control(CC) ->
    normalize_cache_control([CC]).

%% @doc Return whether the request or node opts require cached results only.
only_if_cached(Req, Opts) ->
    lists:member(<<"only-if-cached">>, cache_control(Req, Opts)).

%% @doc Run a message against Base, with the device being swapped out for
%% the device found at `Key'. After execution, the device is swapped back
%% to the original device if the device is the same as we left it.
run_as(Key, Base, Path, Opts) when not is_map(Path) ->
    run_as(Key, Base, #{ <<"path">> => Path }, Opts);
run_as(Key, Base, Req, Opts) ->
    % Store the original device so we can restore it after execution
    BaseDevice = hb_maps:get(<<"device">>, Base, not_found, Opts),
    ?event({running_as, {key, {explicit, Key}}, {req, Req}}),
    % Prepare the message with the specialized device configuration.
    % This sets up the device context for the specific operation type.
    DeviceSet =
        hb_maps:get(
            << Key/binary, "-device">>,
            Base,
            default_device(Base, Key, Opts),
            Opts
        ),
    Settings =
        #{
            <<"device">> => DeviceSet,
            % Configure input prefix for proper message routing within the device
            <<"input-prefix">> =>
                case hb_maps:get(<<"input-prefix">>, Base, not_found, Opts) of
                    not_found -> <<"process">>;
                    Prefix -> Prefix
                end,
            % Configure output prefixes for result organization
            <<"output-prefixes">> =>
                hb_maps:get(
                    <<Key/binary, "-output-prefixes">>,
                    Base,
                    undefined, % Undefined in set will be ignored.
                    Opts
                )
        },
    % A caller may give `Base' as its `normalized-base' (`hb_ao'): a state
    % already in the form a device receives it. The device is then given the
    % prepared state as its own, and the result is handed back as the device
    % left it: the caller normalises what the device changed
    % (`normalize_changed/3').
    Normalized =
        maps:get(<<"normalized-base">>, Opts, undefined) =:= Base
            andalso lists:all(
                fun(V) -> V == undefined orelse is_binary(V) end,
                maps:values(Settings)
            ),
    RunOpts = maps:remove(<<"normalized-base">>, Opts),
    % Without a hashpath to keep, resolving `set' gives the state these keys
    % (and normalises it, as the execution below does again), which
    % `set_keys/3' does without resolving the state.
    {ok, PreparedMsg} =
        case hb_opts:get(hashpath, update, RunOpts) of
            ignore -> {ok, set_keys(ensure_process_key(Base, RunOpts), Settings, RunOpts)};
            _ ->
                hb_ao:resolve(
                    ensure_process_key(Base, RunOpts),
                    Settings#{ <<"path">> => <<"set">> },
                    RunOpts
                )
        end,
    ?event(debug_prefix,
        {input_prefix, hb_maps:get(<<"output-prefixes">>, PreparedMsg, not_found, Opts)
    }),
    % Execute the message through the specialized device.
    {Status, BaseResult} =
        hb_ao:resolve(
            PreparedMsg,
            Req,
            case Normalized of
                true -> RunOpts#{ <<"normalized-base">> => PreparedMsg };
                false -> RunOpts
            end
        ),
    % Restore the original device context after execution.
    % This ensures the process maintains its identity after device delegation.
    case {Status, BaseResult} of
        {ok, #{ <<"device">> := DeviceSet }} when Normalized ->
            {ok, set_keys(BaseResult, #{ <<"device">> => BaseDevice }, RunOpts)};
        {ok, #{ <<"device">> := DeviceSet }} ->
            {ok, hb_ao:set(BaseResult, #{ <<"device">> => BaseDevice }, RunOpts)};
        _ ->
            ?event({returning_base_result, BaseResult}),
            {Status, BaseResult}
    end.

%% @doc Change the message to for that has the device set as this module.
%% In situations where the key that is `run_as' returns a message with a 
%% transformed device, this is useful.
as_process(Base, Opts) ->
    hb_ao:set(Base, #{ <<"device">> => <<"process@1.0">> }, Opts).

%% @doc `hb_ao:get/3' of one top-level key of a process state, without
%% resolving the state. A resolution normalises every key of its base to
%% return one of them: on a process with one published key per player, each
%% read cost O(published keys), and a slot read and wrote its bookkeeping keys
%% (`at-slot', `device', `results', `snapshot') ~20 times. An integer, which
%% normalising returns unchanged, is read directly when the state's device
%% serves the key as `message@1.0' does; anything else is resolved.
get_key(Key, Base, Opts) ->
    case is_map(Base) andalso maps:find(Key, Base) of
        {ok, Value} when is_integer(Value) ->
            case message_key(Base, Key, Opts) of
                true -> Value;
                false -> hb_ao:get(Key, Base, Opts)
            end;
        _ -> hb_ao:get(Key, Base, Opts)
    end.

%% @doc `hb_ao:set/3' of top-level keys of a process state, without resolving
%% the state (`get_key/3'). When the state's device sets keys as `message@1.0'
%% does, each key is set as `hb_state_patch' sets the keys a patch writes:
%% plainly where the state allows it, through `hb_ao:set/4' otherwise.
%% `undefined' values are skipped, as `message@1.0' skips them.
set_keys(Base, Values, Opts) when is_map(Base) ->
    case message_key(Base, <<"set">>, Opts) of
        true ->
            maps:fold(
                fun(_Key, undefined, Acc) -> Acc;
                   (Key, Value, Acc) -> hb_state_patch:base_set(Acc, Key, Value, Opts)
                end,
                Base,
                Values
            );
        false -> hb_ao:set(Base, Values, Opts)
    end;
set_keys(Base, Values, Opts) ->
    hb_ao:set(Base, Values, Opts).

%% @doc Set top-level keys of a state that `run_as/4' returned from a
%% `normalized-base', normalising it as `hb_ao:set/3' would. Every key the
%% device left as it received it is already normalised; a device that states
%% its change (`process-cache-delta': the state is its input with these
%% patches and results applied, as `lib_process_cache' replays it) changed
%% only the keys its patches root at and `results', so only those are
%% normalised, as the resolver normalises a base (`hb_ao' resolve stage 2).
%% Any other state is set with `hb_ao:set/3'.
normalize_changed(State, Values, Opts) ->
    case changed_keys(State, Opts) of
        {ok, Keys} ->
            Changed = maps:with(Keys, State),
            {ok, Decoded} =
                hb_ao:raw(<<"structured@1.0">>, <<"to">>, Changed, #{}, Opts),
            set_keys(
                maps:merge(State, hb_ao:execution_input(Decoded, Opts)),
                Values,
                Opts
            );
        full -> hb_ao:set(State, Values, Opts)
    end.

changed_keys(State, Opts) when is_map(State) ->
    Delta = hb_private:get(<<"process-cache-delta">>, State, not_found, Opts),
    Plain =
        not is_map_key(<<"commitments">>, State)
            andalso not is_map_key(<<"ao-types">>, State),
    case {Plain, Delta} of
        {true, #{ <<"patches">> := Patches, <<"results">> := _ }} when is_list(Patches) ->
            case hb_state_patch:roots(Patches, Opts) of
                {ok, Roots} ->
                    Keys = [<<"results">> | Roots],
                    case lists:any(
                            fun(Key) -> is_map_key(<<Key/binary, "+link">>, State) end,
                            Keys) of
                        false -> {ok, Keys};
                        true -> full
                    end;
                error -> full
            end;
        _ -> full
    end;
changed_keys(_State, _Opts) ->
    full.

%% @doc Whether the device of `Base' serves `Key' with the function that
%% `message@1.0' serves it with.
message_key(Base, Key, Opts) ->
    try
        {_, _, Fun} = hb_device:message_to_fun(Base, Key, Opts),
        {_, _, MessageFun} = hb_device:message_to_fun(#{}, Key, Opts),
        Fun =:= MessageFun
    catch _:_ -> false
    end.

%% @doc Set the results of the current process.
set_results(State, Results, Opts) ->
    {ok, hb_ao:set(State, #{ <<"results">> => Results }, Opts)}.


%% @doc Helper function to store a copy of the `process' key in the message.
ensure_process_key(Base, Opts) ->
    case hb_maps:get(<<"process">>, Base, not_found, Opts) of
        not_found ->
            % If the message has lost its signers, we need to re-read it from
            % the cache. This can happen if the message was 'cast' to a different
            % device, leading the signers to be unset.
            {ok, Committed} = hb_message:with_only_committed(Base, Opts),
            ?event(
                {process_key_before_set,
                    {base, Base},
                    {process_msg, Base},
                    {committed, Committed}
                }
            ),
            Res =
                hb_ao:set(
                    hb_message:uncommitted(Base, Opts),
                    #{ <<"process">> => Committed },
                    Opts#{ <<"hashpath">> => ignore }
                ),
            ?event(
                {set_process_key_res,
                    {base, Base},
                    {process_msg, Base},
                    {res, Res}
                }
            ),
            Res;
        _ -> Base
    end.

%% @doc Returns the default device for a given piece of process functionality.
default_device(Base, Key, Opts) ->
    NormKey = hb_ao:normalize_key(Key),
    case {NormKey, hb_util:deep_get(<<"process/variant">>, Base, Opts)} of
        {<<"execution">>, <<"ao.TN.1">>} -> <<"genesis-wasm@1.0">>;
        _ -> default_device_index(NormKey)
    end.
default_device_index(<<"scheduler">>) -> <<"scheduler@1.0">>;
default_device_index(<<"execution">>) -> <<"genesis-wasm@1.0">>;
default_device_index(<<"push">>) -> <<"push@1.0">>.

%% @doc Return whether a message is a pushed result. `push@1.0` sets these
%% provenance keys before signing, so the signature attests the result's
%% origin, not an explicit request from the signer.
is_pushed(Msg, Opts) when is_map(Msg) ->
    lists:any(
        fun(Key) -> hb_maps:find(Key, Msg, Opts) =/= error end,
        [
            <<"from-process">>,
            <<"from-uncommitted">>,
            <<"from-base">>,
            <<"from-scheduler">>,
            <<"from-authority">>
        ]
    );
is_pushed(_, _) -> false.

%% @doc Run the node's `on/schedule' hook on a message that is about to be
%% assigned by this node's scheduler, or about to leave this node for another
%% node's scheduler as an outbox delivery. `Source' says where it came from:
%% `source' (`http', `delivery' or `local'), `from-process' for a delivery,
%% `remote => true' for a delivery that leaves, and `priv/ip' for a message
%% that came over HTTP. Returns `true' to go on, or `{error, Refusal}'. With
%% no handler this is one lookup and builds nothing.
%%
%% A refusal always has an error status (403 when the handler gives none),
%% and a delivery's is 402, which a deliverer retries: a handler can never make
%% a deliverer drop (400, 413), redirect (307) or finish (200, 409) a message.
schedule_hook(ProcID, Msg, Source, Opts) ->
    case hb_hook:find(<<"schedule">>, Opts) of
        [] -> true;
        _ ->
            Priv = maps:get(<<"priv">>, Source, #{}),
            HookReq =
                Source#{
                    <<"body">> => Msg,
                    <<"process">> => hb_util:human_id(ProcID),
                    <<"priv">> => Priv#{ <<"hook-caller">> => <<"kernel">> }
                },
            case hb_hook:on(<<"schedule">>, HookReq, maps:without(?NODE_KEY_OPTS, Opts)) of
                {error, Refusal} ->
                    ?event(scheduling,
                        {refused_by_schedule_hook, {proc_id, ProcID}, {refusal, Refusal}}),
                    {error, hook_refusal(maps:get(<<"source">>, Source, <<"local">>), Refusal)};
                _ -> true
            end
    end.

hook_refusal(Source, Body) when not is_map(Body) ->
    hook_refusal(Source, #{ <<"body">> => Body });
hook_refusal(<<"delivery">>, Refusal) -> Refusal#{ <<"status">> => 402 };
hook_refusal(_, Refusal = #{ <<"status">> := Status })
        when is_integer(Status), Status >= 400, Status =< 599 ->
    Refusal;
hook_refusal(_, Refusal) -> Refusal#{ <<"status">> => 403 }.
