%%% @doc The encoded, signed replies to `now' reads served from the
%%% published-key view (`hb_http_server:view_read/3'), so that a node with
%%% `force-signed' signs each published value about once per slot, however
%%% many clients read it.
%%%
%%% A process's published key at a slot never changes, and the reply to a read
%%% of it is a function of the signer, the path, the slot, the status and the
%%% reply's encoding (codec, content type, bundling). So the whole reply --
%%% status, headers and body, signature included -- is kept under
%%% `{ProcID, Signer, Path, Variant}' with the slot it states. A read at that
%%% slot or older is served the kept reply; a read at a newer slot replaces it.
%%% The RSA-4096 signature was ~6 ms of CPU of a ~8.5 ms signed read on the
%%% public node's i7-6700 (2026-12-05), and that node is read by many clients
%%% polling the same few keys.
%%%
%%% One reader encodes and signs a cold reply; readers that arrive meanwhile
%%% wait for it (or for its process to exit) rather than signing it again.
%%%
%%% The replies' bytes are bounded by `signed-read-cache-bytes' (default
%%% 64 MiB; 0 turns the cache off). Over the bound, a sweep drops the replies
%%% whose process has moved past their slot and those not read since the last
%%% sweep (a reply read once is dropped at the first sweep after it), then,
%%% if still over three quarters of the bound, any others: a CLOCK
%%% approximation of least recently used, whose hits write only the first
%%% time after a sweep.
%%%
%%% Rows: `{Key, Slot, Token, State, Bytes, Referenced}', `State' being
%%% `{pending, Pid}' or `{ready, Reply}'; `{?BYTES, Total}'; `{?SWEEP, Pid}'.
-module(hb_signed_reads).
-export([reply/5, bytes/0, clear/0]).
-include("include/hb.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(TABLE, hb_signed_reads).
-define(WAITERS, hb_signed_reads_waiters).
-define(BYTES, '$bytes').
-define(SWEEP, '$sweep').
-define(DEFAULT_MAX, 67108864).
%% How long a reader waits for another to sign the reply it needs, before it
%% signs one itself.
-define(WAIT_MS, 5000).
%% Lookups before a reader stops looking and encodes the reply itself.
-define(TRIES, 4).

%% @doc The reply to a signed view read of `ProcID' at `Slot', under `Key'
%% (signer, path, status and encoding): the kept one, or `Encode()', kept.
reply(ProcID, Key, Slot, Encode, Opts) ->
    case max_bytes(Opts) of
        0 -> Encode();
        Max -> serve(?TRIES, {ProcID, Key}, Slot, Encode, Max)
    end.

serve(0, _Key, _Slot, Encode, _Max) -> Encode();
serve(Tries, Key, Slot, Encode, Max) ->
    Tab = table(),
    case ets:lookup(Tab, Key) of
        [{_, Held, _, {ready, Reply}, _, Referenced}] when Held >= Slot ->
            Referenced == 0 andalso ets:update_element(Tab, Key, {6, 1}),
            Reply;
        [{_, Held, Token, {pending, Leader}, _, _}] when Held >= Slot ->
            case is_process_alive(Leader) of
                true ->
                    case wait(Tab, Key, Leader) of
                        timeout -> Encode();
                        _ -> serve(Tries - 1, Key, Slot, Encode, Max)
                    end;
                false ->
                    lead(Tries, Tab, Key, Slot, {Held, Token, 0}, Encode, Max)
            end;
        [{_, Held, Token, _, Bytes, _}] ->
            lead(Tries, Tab, Key, Slot, {Held, Token, Bytes}, Encode, Max);
        [] ->
            lead(Tries, Tab, Key, Slot, none, Encode, Max)
    end.

%% Claim the row for `Slot' -- in place of `Old', the row this reader saw --
%% then encode the reply, keep it and wake the readers waiting for it.
lead(Tries, Tab, Key, Slot, Old, Encode, Max) ->
    Token = make_ref(),
    Pending = {Key, Slot, Token, {pending, self()}, 0, 0},
    Claimed =
        case Old of
            none -> ets:insert_new(Tab, Pending);
            {Held, OldToken, OldBytes} ->
                case replace(Tab, Key, Held, OldToken, Pending) of
                    true -> OldBytes > 0 andalso add_bytes(Tab, -OldBytes), true;
                    false -> false
                end
        end,
    case Claimed of
        false -> serve(Tries - 1, Key, Slot, Encode, Max);
        true ->
            Reply =
                try Encode()
                catch Class:Reason:Stack ->
                    ets:select_delete(Tab, [{{Key, Slot, Token, '_', '_', '_'}, [], [true]}]),
                    wake(Key),
                    erlang:raise(Class, Reason, Stack)
                end,
            Bytes = size_of(Reply),
            case Bytes =< Max div 16 of
                true ->
                    % Counted before it is kept, so a reader killed between
                    % the two overcounts, never undercounts.
                    Total = add_bytes(Tab, Bytes),
                    Ready = {Key, Slot, Token, {ready, Reply}, Bytes, 0},
                    case replace(Tab, Key, Slot, Token, Ready) of
                        true -> Total > Max andalso sweep(Tab, Max);
                        false -> add_bytes(Tab, -Bytes)
                    end;
                false ->
                    ets:select_delete(Tab, [{{Key, Slot, Token, '_', '_', '_'}, [], [true]}])
            end,
            wake(Key),
            Reply
    end.

%% Replace the row of `Key' if it is still the one with `Slot' and `Token'.
replace(Tab, Key, Slot, Token, New) ->
    ets:select_replace(Tab, [{{Key, Slot, Token, '_', '_', '_'}, [], [{const, New}]}]) == 1.

%% Wait for the reader that is encoding `Key' to keep it, or to exit.
wait(Tab, Key, Leader) ->
    Waiters = waiters(),
    Waiter = {Key, self()},
    ets:insert(Waiters, Waiter),
    Monitor = erlang:monitor(process, Leader),
    Res =
        case ets:lookup(Tab, Key) of
            [{_, _, _, {pending, Leader}, _, _}] ->
                receive
                    {?MODULE, Key} -> ok;
                    {'DOWN', Monitor, process, _, _} -> down
                after ?WAIT_MS -> timeout
                end;
            _ -> ok
        end,
    erlang:demonitor(Monitor, [flush]),
    ets:delete_object(Waiters, Waiter),
    receive {?MODULE, Key} -> ok after 0 -> ok end,
    Res.

wake(Key) ->
    lists:foreach(fun({_, Pid}) -> Pid ! {?MODULE, Key} end, ets:take(waiters(), Key)).

%% Drop replies until the total is at most three quarters of `Max': first
%% those whose process has published a newer slot or that nobody has read
%% since the last sweep, then any others. One reader sweeps at a time.
sweep(Tab, Max) ->
    case lock(Tab) of
        false -> ok;
        true ->
            try
                Low = Max * 3 div 4,
                Rows = ets:select(Tab, [{{'$1', '$2', '$3', {ready, '_'}, '$4', '$5'}, [], [{{'$1', '$2', '$3', '$4', '$5'}}]}]),
                Kept =
                    lists:filter(
                        fun({{ProcID, _} = Key, Slot, Token, Bytes, Referenced}) ->
                            Stale = Referenced == 0 orelse newer(ProcID, Slot),
                            case Stale andalso drop(Tab, Key, Slot, Token, Bytes) of
                                true -> false;
                                false ->
                                    ets:update_element(Tab, Key, {6, 0}),
                                    true
                            end
                        end,
                        Rows
                    ),
                lists:foldl(
                    fun({Key, Slot, Token, Bytes, _}, ok) ->
                        case total(Tab) > Low of
                            true -> drop(Tab, Key, Slot, Token, Bytes), ok;
                            false -> ok
                        end
                    end,
                    ok,
                    Kept
                )
            after
                ets:delete_object(Tab, {?SWEEP, self()})
            end
    end.

drop(Tab, Key, Slot, Token, Bytes) ->
    case ets:select_delete(Tab, [{{Key, Slot, Token, '_', '_', '_'}, [], [true]}]) of
        1 -> add_bytes(Tab, -Bytes), true;
        0 -> false
    end.

newer(ProcID, Slot) ->
    case hb_process_view:slot(ProcID) of
        Held when is_integer(Held) -> Held > Slot;
        _ -> false
    end.

lock(Tab) ->
    ets:insert_new(Tab, {?SWEEP, self()}) orelse
        case ets:lookup(Tab, ?SWEEP) of
            [{_, Pid}] ->
                not is_process_alive(Pid) andalso
                    ets:delete_object(Tab, {?SWEEP, Pid}) andalso
                    ets:insert_new(Tab, {?SWEEP, self()});
            [] -> ets:insert_new(Tab, {?SWEEP, self()})
        end.

add_bytes(Tab, N) -> ets:update_counter(Tab, ?BYTES, N, {?BYTES, 0}).

total(Tab) ->
    try ets:lookup_element(Tab, ?BYTES, 2)
    catch error:badarg -> 0
    end.

%% @doc The bytes of the replies kept.
bytes() -> total(table()).

%% @doc Drop every kept reply.
clear() -> ets:delete_all_objects(table()), ok.

%% The bytes a reply holds: its body and its headers' keys and values.
size_of({_Status, Headers, Body}) ->
    maps:fold(
        fun(K, V, Acc) -> Acc + term_bytes(K) + term_bytes(V) + 16 end,
        term_bytes(Body) + 64,
        Headers
    ).

term_bytes(B) when is_binary(B) -> byte_size(B);
term_bytes(T) -> erlang:external_size(T).

max_bytes(Opts) ->
    hb_util:int(hb_opts:get(<<"signed-read-cache-bytes">>, ?DEFAULT_MAX, Opts)).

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

encoder(Counter, Reply) ->
    fun() -> counters:add(Counter, 1, 1), Reply end.

%% A reply is encoded once per slot; a newer slot encodes again, and an older
%% read is served the newer reply.
slot_test() ->
    clear(),
    C = counters:new(1, []),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    R = fun(N) -> {200, #{ <<"read-slot">> => integer_to_binary(N) }, <<"v">>} end,
    ?assertEqual(R(1), reply(P, k, 1, encoder(C, R(1)), #{})),
    ?assertEqual(R(1), reply(P, k, 1, encoder(C, R(9)), #{})),
    ?assertEqual(1, counters:get(C, 1)),
    ?assertEqual(R(2), reply(P, k, 2, encoder(C, R(2)), #{})),
    ?assertEqual(R(2), reply(P, k, 1, encoder(C, R(9)), #{})),
    ?assertEqual(2, counters:get(C, 1)),
    % Another key is its own reply.
    ?assertEqual(R(5), reply(P, other, 2, encoder(C, R(5)), #{})),
    ?assertEqual(3, counters:get(C, 1)),
    % Off: encoded every time.
    ?assertEqual(R(7), reply(P, k, 2, encoder(C, R(7)), #{ <<"signed-read-cache-bytes">> => 0 })),
    ?assertEqual(4, counters:get(C, 1)),
    clear().

%% Many readers of one cold reply: one encodes it, the rest wait for it.
single_flight_test() ->
    clear(),
    C = counters:new(1, []),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Reply = {200, #{}, <<"value">>},
    Slow = fun() -> counters:add(C, 1, 1), timer:sleep(200), Reply end,
    Self = self(),
    N = 50,
    [spawn(fun() -> Self ! {done, reply(P, k, 3, Slow, #{})} end) || _ <- lists:seq(1, N)],
    Results = [receive {done, R} -> R after 5000 -> timeout end || _ <- lists:seq(1, N)],
    ?assertEqual(lists:duplicate(N, Reply), Results),
    ?assertEqual(1, counters:get(C, 1)),
    ?assertEqual([], ets:tab2list(waiters())),
    clear().

%% A reader whose encoding fails, or whose process dies, does not leave the
%% others waiting on it.
leader_failure_test() ->
    clear(),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Reply = {200, #{}, <<"v">>},
    ?assertError(boom, reply(P, k, 1, fun() -> error(boom) end, #{})),
    ?assertEqual([], ets:lookup(table(), {P, k})),
    ?assertEqual(Reply, reply(P, k, 1, fun() -> Reply end, #{})),
    % A leader killed while it encodes: a waiter takes over.
    Self = self(),
    Leader = spawn(fun() -> reply(P, k, 2, fun() -> Self ! encoding, timer:sleep(60000) end, #{}) end),
    receive encoding -> ok end,
    spawn(fun() -> Self ! {done, reply(P, k, 2, fun() -> {200, #{}, <<"w">>} end, #{})} end),
    timer:sleep(50),
    exit(Leader, kill),
    receive {done, R} -> ?assertEqual({200, #{}, <<"w">>}, R) after 2000 -> ?assert(false) end,
    clear().

%% The kept bytes stay within the bound, dropping the stale and the unread
%% first; an oversized reply is served but not kept.
bound_test() ->
    clear(),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Max = 64 * 1024,
    Opts = #{ <<"signed-read-cache-bytes">> => Max },
    Body = binary:copy(<<"x">>, 1000),
    Reply = {200, #{}, Body},
    Hot = {200, #{}, <<"hot">>},
    lists:foreach(
        fun(I) ->
            reply(P, {key, I}, 1, fun() -> Reply end, Opts),
            ?assert(bytes() =< Max),
            % One key read all along.
            ?assertEqual(Hot, reply(P, hot, 1, fun() -> Hot end, Opts))
        end,
        lists:seq(1, 1000)
    ),
    ?assert(bytes() =< Max),
    ?assert(bytes() > 0),
    ?assertMatch([{_, 1, _, {ready, Hot}, _, _}], ets:lookup(table(), {P, hot})),
    Big = {200, #{}, binary:copy(<<"x">>, Max)},
    Before = bytes(),
    ?assertEqual(Big, reply(P, big, 1, fun() -> Big end, Opts)),
    ?assertEqual([], ets:lookup(table(), {P, big})),
    ?assertEqual(Before, bytes()),
    % A replaced reply's bytes leave the count.
    clear(),
    reply(P, k, 1, fun() -> Reply end, Opts),
    One = bytes(),
    reply(P, k, 2, fun() -> Reply end, Opts),
    ?assertEqual(One, bytes()),
    clear().

%% A sweep drops a reply whose process has published a newer slot.
sweep_stale_test() ->
    clear(),
    P = hb_util:human_id(crypto:strong_rand_bytes(32)),
    Q = hb_util:human_id(crypto:strong_rand_bytes(32)),
    ok = hb_process_view:update(P, 1, #{ <<"at-slot">> => 1 }, full, #{}),
    Reply = {200, #{}, <<"v">>},
    % Each read twice, so that neither is dropped as unread.
    [reply(X, k, 1, fun() -> Reply end, #{}) || X <- [P, P, Q, Q]],
    ok = hb_process_view:update(P, 2, #{ <<"at-slot">> => 2 }, full, #{}),
    sweep(table(), 1 bsl 30),
    ?assertEqual([], ets:lookup(table(), {P, k})),
    ?assertMatch([_], ets:lookup(table(), {Q, k})),
    hb_process_view:forget(P),
    clear().
