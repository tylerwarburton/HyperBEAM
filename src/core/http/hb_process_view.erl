%%% @doc The published state of each process, by key, in memory: what
%%% `GET /<pid>~process@1.0/now/<key>' answers, without resolving the process.
%%%
%%% With `process-now-from-cache' (the node serves `now' from the newest
%%% stored slot), that read loaded the process definition, resolved
%%% `process@1.0' and `now', materialised the newest stored state and resolved
%%% the key on it: ~43k reductions and ~15 ms of CPU a read (bench/msgpath.mjs,
%%% `--poll-ms'). The process cache tells this module every slot it stores
%%% (`update/5', after the store and its hot cache), with the slot's patch
%%% list when the slot is a delta: the rows of the keys the patches name, and
%%% of `results' and `at-slot', which every slot sets, are replaced; a slot
%%% without one (a checkpoint, a full state) replaces them all. A slot older
%%% than the one held is ignored: the view only moves forward, as the head
%%% does.
%%%
%%% `read/3' answers only what the view holds for the process's newest slot,
%%% and only for a request the generic path would answer from that same
%%% state: no `max-age' (in the request or the node's `process-now-max-age'),
%%% `process-now-from-cache' set. Anything else -- a key the view does not
%%% hold, a process it has not seen since the node started -- is `miss', and
%%% the request goes the generic way, so absent keys, errors and status codes
%%% are the generic path's own. The answer is the value as the generic path's
%%% result: forced to a message when the request forces messages
%%% (`hb_ao:force_message/2').
%%%
%%% It also keeps the `results' of each process's newest `?RESULTS_KEEP'
%%% slots, so `GET /<pid>~process@1.0/compute&slot=<n>/results/<path>' -- a
%%% client reading what its own slot answered -- is answered without
%%% copying slot n's whole state out of the hot cache and resolving on it.
%%%
%%% A results read of a slot the view does not hold yet, but which is durable
%%% and will be computed here anyway (the process's worker runs and its
%%% scheduler computes every slot it assigns, `process-compute-on-schedule'),
%%% waits for the view to reach the slot, up to `process-view-wait-ms'. The
%%% client polling for its reply otherwise went the generic way on every
%%% early poll: loading the process definition and resolving a compute that
%%% the worker was already doing (~10% of a 15-pair order book's CPU). A wait
%%% that times out is `miss', so the generic path still answers it.
%%%
%%% Rows: `{{ProcID, Key}, Value}', `{{ProcID, {results, Slot}}, Results}'
%%% and `{{ProcID, '$slot'}, Slot}'. Waiters: `{ProcID, Slot, Pid}'.
-module(hb_process_view).
-export([update/5, read/3, read_signed/3, slot/1, held/1, forget/1, enabled/1]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(TABLE, hb_process_view).
-define(SLOT, '$slot').
%% A process's write generation: odd while `update/5' rewrites its rows, so a
%% reader can tell that a value and the slot it names come from one slot
%% (`read_signed/3').
-define(GEN, '$gen').
%% The device of a process's published state, which answers the keys the
%% state does not hold.
-define(DEVICE, '$device').
%% Keys every computed slot sets besides its patches (`hb_state_patch:apply/5').
-define(EVERY_SLOT, [<<"results">>, <<"at-slot">>]).
%% Never published by `now' (`dev_process:without_snapshot').
-define(UNSERVED, [<<"snapshot">>, <<"priv">>]).
-define(RESULTS_KEEP, 512).
-define(WAITERS, hb_process_view_waiters).

enabled(Opts) ->
    hb_util:atom(hb_opts:get(<<"process-now-view">>, true, Opts)) =/= false.

%% @doc Record slot `Slot' of `ProcID', its public state `Public'. `Patches'
%% is the slot's patch list, or `full' when the slot is not a delta of the
%% one before it.
update(RawProcID, Slot, Public, Patches, Opts) when is_integer(Slot), is_map(Public) ->
    ProcID = hb_util:human_id(RawProcID),
    case enabled(Opts) of
        false -> ok;
        true ->
            Tab = table(),
            case slot(ProcID) of
                Held when is_integer(Held), Slot =< Held -> ok;
                Held ->
                    Keys =
                        case {Patches, Held} of
                            {_, none} -> all;
                            {full, _} -> all;
                            _ when Held =/= Slot - 1 -> all;
                            _ ->
                                case hb_state_patch:roots(Patches, Opts) of
                                    {ok, Roots} -> lists:usort(Roots ++ ?EVERY_SLOT);
                                    error -> all
                                end
                        end,
                    bump(Tab, ProcID),
                    write(Tab, ProcID, Keys, Public),
                    ets:insert(Tab, {{ProcID, ?DEVICE},
                        maps:get(<<"device">>, Public, <<"message@1.0">>)}),
                    case maps:find(<<"results">>, Public) of
                        {ok, Results} when is_map(Results) ->
                            ets:insert(Tab, {{ProcID, {results, Slot}}, Results});
                        _ -> ok
                    end,
                    ets:delete(Tab, {ProcID, {results, Slot - ?RESULTS_KEEP}}),
                    ets:insert(Tab, {{ProcID, ?SLOT}, Slot}),
                    bump(Tab, ProcID),
                    wake(ProcID, Slot)
            end
    end;
update(_ProcID, _Slot, _Public, _Patches, _Opts) -> ok.

write(Tab, ProcID, all, Public) ->
    % The keys only: the slots' results stay.
    ets:select_delete(Tab, [{{{ProcID, '$1'}, '_'}, [{is_binary, '$1'}], [true]}]),
    ets:insert(Tab,
        [ {{ProcID, K}, V} || {K, V} <- maps:to_list(Public), served(K) ]);
write(Tab, ProcID, Keys, Public) ->
    lists:foreach(
        fun(K) ->
            case served(K) andalso maps:find(K, Public) of
                false -> ok;
                {ok, V} -> ets:insert(Tab, {{ProcID, K}, V});
                error -> ets:delete(Tab, {ProcID, K})
            end
        end,
        Keys
    ).

served(K) when is_binary(K) ->
    not lists:member(K, ?UNSERVED) andalso not hb_private:is_private(K);
served(_) -> false.

%% @doc The slot the view holds for a process, or `none'.
slot(ProcID) ->
    try ets:lookup_element(?TABLE, {ProcID, ?SLOT}, 2)
    catch error:badarg -> none
    end.

%% @doc `{ok, Slot, State}': the newest slot the view holds for a process and
%% its public keys, from memory only, or `not_found'. Never computes, loads
%% or waits, so a caller on the scheduling path (a hook) can read another
%% process's published state without asking that process's worker.
held(RawProcID) ->
    ProcID = hb_util:human_id(RawProcID),
    case slot(ProcID) of
        none -> not_found;
        Slot ->
            Rows =
                try ets:select(?TABLE, [{{{ProcID, '$1'}, '$2'}, [{is_binary, '$1'}], [{{'$1', '$2'}}]}])
                catch error:badarg -> []
                end,
            {ok, Slot, maps:from_list(Rows)}
    end.

%% @doc Drop a process from the view.
forget(ProcID) ->
    try ets:select_delete(?TABLE, [{{{ProcID, '_'}, '_'}, [], [true]}]), ok
    catch error:badarg -> ok
    end.

%% @doc `{ok, Result}' (as `hb_ao:resolve_many/2' gives it) for a `now' read of `Key' of `ProcID' the view can
%% answer as the generic path would, else `miss'. `Req' is the request
%% singleton, `Opts' the request's resolution options.
read(ProcID, Key, Req, Opts) ->
    case servable(Req, Opts) andalso slot(ProcID) =/= none of
        false -> miss;
        true ->
            try ets:lookup(?TABLE, {ProcID, Key}) of
                [{_, Value}] -> hb_ao:force_message({ok, Value}, Opts);
                [] -> absent(ProcID, Key, Opts)
            catch error:badarg -> miss
            end
    end.

%% A key the view does not hold for a process whose whole published state it
%% holds: what the generic path answers, without resolving the process. It
%% answers `not_found' for a key that is plain data of the state and absent
%% from it, so the view does too, as `hb_ao:resolve_many/2' gives it. A key
%% the state's device answers itself (`keys', `id', `info', ...) is a miss,
%% and goes the generic way. On public, 404s were a third of every `now'
%% read, and each paid the generic path in full: 1-1.7 s of a saturated
%% node, for an address-keyed key a wallet does not have (2026-12-13).
absent(ProcID, Key, Opts) ->
    case served(Key) andalso plain_key(device(ProcID), Key, Opts) of
        true -> hb_ao:force_message({error, not_found}, Opts);
        false -> miss
    end.

%% Whether `Key' of a message on device `Dev' resolves as plain data: to the
%% same handler a key no device names does.
plain_key(Dev, Key, Opts) ->
    Stub = #{ <<"device">> => Dev },
    Probe = <<"hb-process-view-absent-probe">>,
    try
        Of = fun(K) -> hb_device:message_to_fun(Stub, K, Opts) end,
        Of(Key) =:= Of(Probe)
    catch _:_ -> false
    end.

device(ProcID) ->
    try ets:lookup_element(?TABLE, {ProcID, ?DEVICE}, 2)
    catch error:badarg -> <<"message@1.0">>
    end.
read(Path, Req, Opts) ->
    case parse(Path) of
        {ok, ProcID, Key} -> read(ProcID, Key, Req, Opts);
        {results, ProcID, Slot, Parts} -> read_results(ProcID, Slot, Parts, Req, Opts);
        miss -> miss
    end.

%% @doc `{ok, Result, Slot}' for a `now' read of `Path' the view can answer,
%% with the slot whose published state holds the value, else `miss'. The pair
%% is read between two looks at the process's write generation, so a value
%% is never named with a slot it does not belong to: a node that signs the
%% pair (`hb_http_server', `force-signed') signs what that slot published.
%% It never waits: a slot being computed is not the newest published one.
read_signed(Path, Req, Opts) ->
    case parse(Path) of
        {ok, ProcID, Key} ->
            case servable(Req, Opts) of
                true -> consistent(ProcID, Key, Opts, 3);
                false -> miss
            end;
        _ -> miss
    end.

consistent(_ProcID, _Key, _Opts, 0) -> miss;
consistent(ProcID, Key, Opts, Tries) ->
    Gen = gen(ProcID),
    case Gen rem 2 == 0 andalso slot(ProcID) of
        false -> consistent(ProcID, Key, Opts, Tries - 1);
        none -> miss;
        Slot ->
            Read =
                try ets:lookup(?TABLE, {ProcID, Key})
                catch error:badarg -> []
                end,
            case {Read, gen(ProcID) == Gen} of
                {_, false} -> consistent(ProcID, Key, Opts, Tries - 1);
                {[{_, Value}], true} ->
                    {ok, Msg} = hb_ao:force_message({ok, Value}, Opts),
                    {ok, Msg, Slot};
                {[], true} ->
                    case absent(ProcID, Key, Opts) of
                        miss -> miss;
                        NotFound -> {absent, NotFound}
                    end
            end
    end.

gen(ProcID) ->
    try ets:lookup_element(?TABLE, {ProcID, ?GEN}, 2)
    catch error:badarg -> 0
    end.

bump(Tab, ProcID) ->
    ets:update_counter(Tab, {ProcID, ?GEN}, 1, {{ProcID, ?GEN}, 0}).

%% A value under the `results' of a slot the view holds, at or below its
%% newest: what the generic path reads from the slot's stored state.
read_results(ProcID, Slot, Parts, Req, Opts) ->
    case enabled(Opts) andalso unforced(Req) andalso slot(ProcID) of
        Held when is_integer(Held), Slot =< Held -> lookup_results(ProcID, Slot, Parts, Opts);
        Held when is_integer(Held) ->
            case await(ProcID, Slot, Opts) of
                ok -> lookup_results(ProcID, Slot, Parts, Opts);
                timeout -> miss
            end;
        _ -> miss
    end.

lookup_results(ProcID, Slot, Parts, Opts) ->
    try ets:lookup(?TABLE, {ProcID, {results, Slot}}) of
        [{_, Results}] ->
            case walk(Parts, Results) of
                {ok, Value} -> hb_ao:force_message({ok, Value}, Opts);
                miss -> miss
            end;
        [] -> miss
    catch error:badarg -> miss
    end.

%% Wait for the view to reach `Slot', when it is certain to be computed here
%% without this request asking: durable, the worker running, and the
%% scheduler computing every slot it assigns.
await(ProcID, Slot, Opts) ->
    Wait = hb_util:int(hb_opts:get(<<"process-view-wait-ms">>, 30000, Opts)),
    case Wait > 0 andalso computed_on_schedule(Opts) andalso Slot =< durable(ProcID)
            andalso is_pid(hb_name:lookup({process_worker, ProcID})) of
        false -> timeout;
        true ->
            Tab = waiters(),
            Waiter = {ProcID, Slot, self()},
            ets:insert(Tab, Waiter),
            Res =
                case slot(ProcID) of
                    Held when is_integer(Held), Held >= Slot -> ok;
                    _ ->
                        receive {?MODULE, ProcID, _} -> ok
                        after Wait -> timeout
                        end
                end,
            ets:delete_object(Tab, Waiter),
            receive {?MODULE, ProcID, _} -> ok after 0 -> ok end,
            Res
    end.

wake(ProcID, Slot) ->
    case ets:whereis(?WAITERS) of
        undefined -> ok;
        Tab ->
            lists:foreach(
                fun({_, S, Pid} = Waiter) when S =< Slot ->
                        ets:delete_object(Tab, Waiter),
                        Pid ! {?MODULE, ProcID, Slot};
                   (_) -> ok
                end,
                ets:lookup(Tab, ProcID)
            )
    end.

computed_on_schedule(Opts) ->
    hb_util:atom(hb_opts:get(<<"process-compute-on-schedule">>, true, Opts)) =/= false
        andalso (hb_opts:get(<<"process-workers">>, false, Opts) == true orelse
            hb_opts:get(<<"process-worker-spawn">>, false, Opts) == true).

%% The newest durable slot of a process scheduled here (`dev_scheduler_cache'
%% keeps the table), or -1.
durable(ProcID) ->
    try ets:lookup(dev_scheduler_durable, ProcID) of
        [{_, Slot}] when is_integer(Slot) -> Slot;
        _ -> -1
    catch error:badarg -> -1
    end.

walk([], Value) -> {ok, Value};
walk([Part | Rest], Map) when is_map(Map) ->
    case maps:find(Part, Map) of
        {ok, Value} -> walk(Rest, Value);
        error -> miss
    end;
walk(_Parts, _Value) -> miss.

unforced(Req) ->
    not (is_map(Req) andalso
        (is_map_key(<<"only-if-cached">>, Req) orelse
         only_if_cached(maps:get(<<"cache-control">>, Req, <<>>)))).

%% A `cache-control' of `no-cache' or `no-store' (the SDK sends no-cache on
%% every read) only switches the result cache off, which the view is not: the
%% generic path answers it from the same newest stored state
%% (`dev_process:now/3'), so it is served here. `only-if-cached' answers only
%% from the result cache, and a `max-age' asks for a fresh enough state: both
%% go the generic way.
servable(Req, Opts) ->
    enabled(Opts) andalso
        hb_util:atom(hb_opts:get(process_now_from_cache, false, Opts)) == true andalso
        hb_opts:get(process_now_max_age, infinity, Opts) == infinity andalso
        not (is_map(Req) andalso
                (is_map_key(<<"max-age">>, Req) orelse
                 is_map_key(<<"only-if-cached">>, Req) orelse
                 only_if_cached(maps:get(<<"cache-control">>, Req, <<>>)))).

only_if_cached(CC) when is_binary(CC) ->
    binary:match(hb_util:to_lower(CC), [<<"only-if-cached">>, <<"max-age">>]) =/= nomatch;
only_if_cached(CC) when is_list(CC) ->
    lists:any(fun(D) -> only_if_cached(hb_util:bin(D)) end, CC);
only_if_cached(_) -> true.

%% @doc `/<43-character id>~process@1.0/now/<key>', the key a single path
%% part and the request without a query. The key is looked up lowercased, as
%% the generic path finds it (`dev_message:get/4', and a device's functions
%% through `hb_util:key_to_atom/1'): the SDK reads `player-<address>' and
%% `stake-<address>' with the address's own capitals, and each of those reads
%% used to miss the view and copy the process's whole state.
parse(<<"/", ID:43/binary, "~process@1.0/now/", Key/binary>>) when byte_size(Key) > 0 ->
    case hb_util:is_human_id(ID) andalso binary:match(Key, [<<"/">>, <<"?">>, <<"&">>, <<"~">>, <<"+">>]) == nomatch of
        true -> {ok, ID, hb_util:lowercase_key(Key)};
        false -> miss
    end;
parse(<<"/", ID:43/binary, "~process@1.0/compute&slot=", Rest/binary>>) ->
    case binary:split(Rest, <<"/">>, [global]) of
        [SlotBin, <<"results">> | Parts] when Parts =/= [] ->
            Simple =
                lists:all(
                    fun(P) ->
                        byte_size(P) > 0 andalso hb_util:to_lower(P) == P andalso
                            binary:match(P, [<<"?">>, <<"&">>, <<"~">>, <<"+">>, <<"=">>]) == nomatch
                    end,
                    Parts
                ),
            case hb_util:is_human_id(ID) andalso Simple andalso hb_util:safe_int(SlotBin) of
                {ok, Slot} when Slot >= 0 -> {results, ID, Slot, Parts};
                _ -> miss
            end;
        _ -> miss
    end;
parse(_) -> miss.

%% The tables are owned by a process that never exits.
table() -> table(?TABLE, [set, {read_concurrency, true}, {write_concurrency, true}]).
waiters() -> table(?WAITERS, [duplicate_bag, {write_concurrency, true}]).

table(Name, Kind) ->
    case ets:whereis(Name) of
        undefined ->
            Self = self(),
            Ref = make_ref(),
            spawn(fun() ->
                try ets:new(Name, [named_table, public | Kind]) of
                    _ -> Self ! Ref, receive never -> ok end
                catch error:badarg -> Self ! Ref
                end
            end),
            receive Ref -> ok end,
            ets:whereis(Name);
        Tab -> Tab
    end.

%%% Tests

%% A key the view does not hold, of a process whose published state it
%% holds, is the generic path's `not_found' when it is plain data, and a
%% miss when the state's device answers it; a process it never saw is a miss.
absent_key_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"process-now-from-cache">> => true },
    ?assertEqual(miss, read(P, <<"stake-x">>, #{}, Opts)),
    ok = update(P, 3, #{ <<"device">> => <<"process@1.0">>, <<"count">> => <<"3">>,
        <<"at-slot">> => 3 }, full, Opts),
    ?assertEqual({error, #{ <<"ao-result">> => <<"body">>, <<"body">> => not_found }},
        read(P, <<"stake-x">>, #{}, Opts)),
    ?assertEqual(hb_ao:force_message({ok, <<"3">>}, Opts), read(P, <<"count">>, #{}, Opts)),
    % Answered by the device: the generic path's.
    [ ?assertEqual(miss, read(P, K, #{}, Opts)) || K <- [<<"keys">>, <<"id">>, <<"compute">>,
        <<"now">>, <<"slot">>, <<"snapshot">>] ],
    % Signed: the same answer, apart from a slot.
    ?assertMatch({absent, {error, _}}, consistent(P, <<"stake-x">>, Opts, 3)),
    ?assertEqual(miss, consistent(P, <<"keys">>, Opts, 3)),
    forget(P).

update_and_read_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"process-now-from-cache">> => true },
    ok = update(P, 1, #{ <<"count">> => <<"1">>, <<"keep">> => <<"k">>,
                         <<"snapshot">> => <<"s">>, <<"at-slot">> => 1 }, full, Opts),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"1">> }}, read(P, <<"count">>, #{}, Opts)),
    ?assertEqual(miss, read(P, <<"snapshot">>, #{}, Opts)),
    ok = update(P, 2, #{ <<"count">> => <<"2">>, <<"keep">> => <<"k">>, <<"at-slot">> => 2 },
        [#{ <<"path">> => <<"/count">>, <<"value">> => <<"2">> }], Opts),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"2">> }}, read(P, <<"count">>, #{}, Opts)),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => 2 }}, read(P, <<"at-slot">>, #{}, Opts)),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"k">> }}, read(P, <<"keep">>, #{}, Opts)),
    % Older slots never move the view back.
    ok = update(P, 1, #{ <<"count">> => <<"1">> }, full, Opts),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"2">> }}, read(P, <<"count">>, #{}, Opts)),
    % A deleted key is gone: the generic path's `not_found', from the view;
    % a request with max-age goes the generic way.
    ok = update(P, 3, #{ <<"keep">> => <<"k">>, <<"at-slot">> => 3 },
        [#{ <<"path">> => <<"/count">>, <<"delete">> => true }], Opts),
    ?assertEqual({error, #{ <<"ao-result">> => <<"body">>, <<"body">> => not_found }},
        read(P, <<"count">>, #{}, Opts)),
    ?assertEqual(miss, read(P, <<"keep">>, #{ <<"max-age">> => <<"5">> }, Opts)),
    % no-cache and no-store only switch the result cache off: served. A
    % freshness bound or only-if-cached goes the generic way.
    ?assertMatch({ok, _}, read(P, <<"keep">>, #{ <<"cache-control">> => <<"no-cache">> }, Opts)),
    ?assertMatch({ok, _}, read(P, <<"keep">>, #{ <<"cache-control">> => [<<"no-store">>, <<"no-cache">>] }, Opts)),
    ?assertEqual(miss, read(P, <<"keep">>, #{ <<"cache-control">> => <<"only-if-cached">> }, Opts)),
    ?assertEqual(miss, read(P, <<"keep">>, #{ <<"cache-control">> => <<"max-age=0">> }, Opts)),
    % A gap in the slots rewrites every key: one its state no longer has is
    % absent.
    ok = update(P, 7, #{ <<"other">> => <<"o">>, <<"at-slot">> => 7 },
        [#{ <<"path">> => <<"/other">>, <<"value">> => <<"o">> }], Opts),
    ?assertMatch({error, _}, read(P, <<"keep">>, #{}, Opts)),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"o">> }}, read(P, <<"other">>, #{}, Opts)),
    forget(P).

results_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{},
    R = fun(N) -> #{ <<"output">> => #{ <<"data">> => integer_to_binary(N) } } end,
    ok = update(P, 1, #{ <<"results">> => R(1), <<"at-slot">> => 1 }, full, Opts),
    ok = update(P, 2, #{ <<"results">> => R(2), <<"at-slot">> => 2 },
        [#{ <<"path">> => <<"/x">>, <<"value">> => <<"1">> }], Opts),
    Path = fun(N, Rest) -> <<"/", P/binary, "~process@1.0/compute&slot=",
        (integer_to_binary(N))/binary, "/results/", Rest/binary>> end,
    Body = fun(V) -> {ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => V }} end,
    ?assertEqual(Body(<<"1">>), read(Path(1, <<"output/data">>), #{}, Opts)),
    ?assertEqual(Body(<<"2">>), read(Path(2, <<"output/data">>), #{}, Opts)),
    ?assertEqual({ok, #{ <<"data">> => <<"2">> }}, read(Path(2, <<"output">>), #{}, Opts)),
    % Ahead of the view, absent, or asked the generic way: a miss.
    ?assertEqual(miss, read(Path(3, <<"output/data">>), #{}, Opts)),
    ?assertEqual(miss, read(Path(2, <<"absent">>), #{}, Opts)),
    ?assertEqual(miss, read(Path(2, <<"output/data">>), #{ <<"only-if-cached">> => true }, Opts)),
    % A full rewrite of the keys keeps the slots' results.
    ok = update(P, 9, #{ <<"results">> => R(9), <<"at-slot">> => 9 }, full, Opts),
    ?assertEqual(Body(<<"2">>), read(Path(2, <<"output/data">>), #{}, Opts)),
    forget(P).

%% A read of a durable slot the view has not reached waits for it; one the
%% scheduler has not made durable, or with no worker to compute it, does not.
await_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"process-workers">> => true, <<"process-view-wait-ms">> => 5000 },
    R = fun(N) -> #{ <<"output">> => #{ <<"data">> => integer_to_binary(N) } } end,
    Path = fun(N) -> <<"/", P/binary, "~process@1.0/compute&slot=",
        (integer_to_binary(N))/binary, "/results/output/data">> end,
    ok = update(P, 1, #{ <<"results">> => R(1), <<"at-slot">> => 1 }, full, Opts),
    Durable = table(dev_scheduler_durable, [set]),
    ets:insert(Durable, {P, 3}),
    % No worker: no wait.
    ?assertEqual(miss, read(Path(2), #{}, Opts)),
    Worker = spawn(fun() -> hb_name:register({process_worker, P}), receive stop -> ok end end),
    timer:sleep(20),
    % Not durable: no wait.
    ?assertEqual(miss, read(Path(4), #{}, Opts)),
    Self = self(),
    spawn(fun() -> Self ! {read, read(Path(3), #{}, Opts)} end),
    timer:sleep(50),
    ok = update(P, 2, #{ <<"results">> => R(2), <<"at-slot">> => 2 }, full, Opts),
    receive {read, _} -> ?assert(false) after 50 -> ok end,
    ok = update(P, 3, #{ <<"results">> => R(3), <<"at-slot">> => 3 }, full, Opts),
    receive {read, Res} ->
        ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"3">> }}, Res)
    after 2000 -> ?assert(false)
    end,
    ?assertEqual([], ets:lookup(waiters(), P)),
    % A wait that times out is a miss.
    ets:insert(Durable, {P, 5}),
    ?assertEqual(miss, read(Path(5), #{}, Opts#{ <<"process-view-wait-ms">> => 30 })),
    ?assertEqual([], ets:lookup(waiters(), P)),
    ets:delete(Durable, P),
    Worker ! stop,
    forget(P).

%% A signed read names the slot its value is from, and is a miss while the
%% process's rows are being rewritten.
read_signed_test() ->
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Opts = #{ <<"process-now-from-cache">> => true },
    Path = <<"/", P/binary, "~process@1.0/now/count">>,
    ?assertEqual(miss, read_signed(Path, #{}, Opts)),
    ok = update(P, 4, #{ <<"count">> => <<"4">>, <<"at-slot">> => 4 }, full, Opts),
    ?assertEqual({ok, #{ <<"ao-result">> => <<"body">>, <<"body">> => <<"4">> }, 4},
        read_signed(Path, #{}, Opts)),
    ?assertMatch({absent, {error, _}}, read_signed(<<"/", P/binary, "~process@1.0/now/absent">>, #{}, Opts)),
    ?assertEqual(miss, read_signed(Path, #{ <<"max-age">> => <<"1">> }, Opts)),
    ?assertEqual(miss, read_signed(Path, #{}, #{})),
    % Mid-rewrite (an odd generation): never served.
    bump(table(), P),
    ?assertEqual(miss, read_signed(Path, #{}, Opts)),
    bump(table(), P),
    ok = update(P, 5, #{ <<"count">> => <<"5">>, <<"at-slot">> => 5 },
        [#{ <<"path">> => <<"/count">>, <<"value">> => <<"5">> }], Opts),
    ?assertMatch({ok, #{ <<"body">> := <<"5">> }, 5}, read_signed(Path, #{}, Opts)),
    forget(P),
    ?assertEqual(miss, read_signed(Path, #{}, Opts)).

parse_test() ->
    ID = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ?assertEqual({ok, ID, <<"count">>}, parse(<<"/", ID/binary, "~process@1.0/now/count">>)),
    ?assertEqual(miss, parse(<<"/", ID/binary, "~process@1.0/now/a/b">>)),
    ?assertEqual({ok, ID, <<"player-abc">>}, parse(<<"/", ID/binary, "~process@1.0/now/Player-AbC">>)),
    ?assertEqual(miss, parse(<<"/", ID/binary, "~process@1.0/now">>)),
    ?assertEqual(miss, parse(<<"/", ID/binary, "~process@1.0/compute/count">>)).
