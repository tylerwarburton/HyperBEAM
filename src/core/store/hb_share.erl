%%% @doc Proof that a directory is the cold share, before anything is shipped
%%% to it.
%%%
%%% A share mount that is not mounted is a plain directory on local disk, and
%%% everything written to it lands there: no error, and no copy offsite
%%% (public, 2026-11-29: an automount stopped for a remount was never started
%%% again, and the cold tier and the journal wrote 103 MB to `/'). So nothing
%%% ships to a directory until it proves, every time, that it is the share:
%%%
%%%   the mount   the mount that holds the directory (`/proc/self/mountinfo',
%%%               the longest mount point above it) is of a network type,
%%%               `share-fstypes' (`nfs,nfs4'). Read from the kernel's own
%%%               table: it never touches the share, so it cannot hang.
%%%   the marker  a file `.hb-share' in the directory or above it, inside that
%%%               same mount. The node never writes it: it is put on the share
%%%               once its mount is checked (`infra/nodes' `hbnodes apply'),
%%%               so it cannot exist on the local disk under the mount point.
%%%
%%% Either one missing and the caller ships nothing, writes nothing, and tries
%%% again later; what it would have shipped stays local. `share-fstypes' `any'
%%% skips the mount check (a test, or a share that is a local disk on
%%% purpose); the marker is always required.
-module(hb_share).
-export([config/1, proof/2, mounted/2, local/1]).
-include_lib("eunit/include/eunit.hrl").

-define(MARKER, ".hb-share").
-define(DEFAULT_FSTYPES, [<<"nfs">>, <<"nfs4">>]).
-define(DEFAULT_TIMEOUT_MS, 5000).
%% Test hook: the mount table to read instead of the kernel's.
-define(MOUNTINFO, {?MODULE, mountinfo}).

%% @doc The proof's settings from a config map (`share-fstypes',
%% `share-timeout-ms').
config(C) ->
    #{ fstypes =>
           case maps:get(<<"share-fstypes">>, C, undefined) of
               undefined -> ?DEFAULT_FSTYPES;
               <<"any">> -> any;
               "any" -> any;
               Types -> [ hb_util:bin(string:trim(T)) || T <- string:split(hb_util:list(Types), ",", all) ]
           end,
       timeout => hb_util:int(maps:get(<<"share-timeout-ms">>, C, ?DEFAULT_TIMEOUT_MS)) }.

%% @doc `ok' when `Dir' is on the share (its mount and its marker), else
%% `{error, Why}'. The marker is looked for through `hb_file:bounded/3', so a
%% hung share answers `{error, ...}' within the timeout.
proof(Dir0, Cfg) ->
    Dir = absolute(Dir0),
    case mount_of(Dir, Cfg) of
        {ok, Point} -> marker(Dir, Point, maps:get(timeout, Cfg, ?DEFAULT_TIMEOUT_MS));
        Error -> Error
    end.

%% @doc `ok' when the mount that holds `Dir' is of a share's type: the check
%% that costs nothing on the share, for every write.
mounted(Dir, Cfg) ->
    case mount_of(absolute(Dir), Cfg) of
        {ok, _} -> ok;
        Error -> Error
    end.

%% @doc A local directory made a share for a test (with `share-fstypes'
%% `any'): created, with its marker. Returns `Path'.
local(Path) ->
    ok = hb_file:ensure_dir(filename:join(hb_util:list(Path), "x")),
    ok = hb_file:write_file(filename:join(hb_util:list(Path), ?MARKER), <<>>),
    Path.

%% Never through the node's file server (`hb_file'): neither the working
%% directory nor the mount table.
absolute(Dir0) ->
    Dir = hb_util:list(Dir0),
    case filename:pathtype(Dir) of
        absolute -> Dir;
        _ -> {ok, Cwd} = prim_file:get_cwd(), filename:join(Cwd, Dir)
    end.

mount_of(Dir, #{ fstypes := any }) ->
    case mount_point(Dir) of
        {ok, {Point, _Type}} -> {ok, Point};
        % No mount table to read (not Linux): the marker is the proof.
        {error, _} -> {ok, "/"}
    end;
mount_of(Dir, #{ fstypes := Types }) ->
    case mount_point(Dir) of
        {ok, {Point, Type}} ->
            case lists:member(Type, Types) of
                true -> {ok, Point};
                false -> {error, {not_share, #{ dir => hb_util:bin(Dir),
                                                mount => hb_util:bin(Point), fstype => Type }}}
            end;
        Error -> Error
    end.

%% The mount that holds `Dir': the longest mount point above it, the last
%% one mounted there when several are.
mount_point(Dir) ->
    case mountinfo() of
        {ok, Bin} ->
            Mounts = [ M || L <- binary:split(Bin, <<"\n">>, [global]), M <- [parse(L)], M =/= skip ],
            Parts = filename:split(Dir),
            Above = [ {length(filename:split(P)), I, P, T}
                    || {I, {P, T}} <- lists:enumerate(Mounts),
                       lists:prefix(filename:split(P), Parts) ],
            case lists:reverse(lists:sort(Above)) of
                [{_, _, P, T} | _] -> {ok, {P, T}};
                [] -> {error, {no_mount, hb_util:bin(Dir)}}
            end;
        {error, Why} -> {error, {mountinfo, Why}}
    end.

mountinfo() ->
    case persistent_term:get(?MOUNTINFO, undefined) of
        undefined -> hb_file:read_file("/proc/self/mountinfo");
        Bin -> {ok, Bin}
    end.

%% `ID Parent Major:Minor Root MountPoint Options [Optional...] - Type Source
%% SuperOptions'; a mount point's spaces are `\040'.
parse(Line) ->
    case binary:split(Line, <<" - ">>) of
        [Left, Right] ->
            case {binary:split(Left, <<" ">>, [global]), binary:split(Right, <<" ">>)} of
                {[_, _, _, _, Point | _], [Type | _]} -> {unescape(Point), Type};
                _ -> skip
            end;
        _ -> skip
    end.

unescape(Point) ->
    binary_to_list(binary:replace(binary:replace(Point, <<"\\040">>, <<" ">>, [global]),
        <<"\\011">>, <<"\t">>, [global])).

%% The marker, in `Dir' or a directory above it no higher than the mount point.
marker(Dir, Point, Timeout) ->
    Candidates = above(Dir, Point),
    Found =
        hb_file:bounded(
            fun() -> lists:any(fun(D) -> hb_file:is_regular(filename:join(D, ?MARKER)) end, Candidates) end,
            Timeout),
    case Found of
        {ok, true} -> ok;
        {ok, false} -> {error, {no_marker, #{ dir => hb_util:bin(Dir), mount => hb_util:bin(Point) }}};
        {error, Why} -> {error, {marker_unreadable, Why}}
    end.

above(Dir, Point) ->
    Parts = filename:split(Dir),
    Floor = length(filename:split(Point)),
    [ filename:join(lists:sublist(Parts, N)) || N <- lists:seq(length(Parts), Floor, -1) ].

%%% Tests

-define(TABLE,
    "22 1 0:21 / / rw,relatime - ext4 /dev/md2 rw\n"
    "30 22 0:45 / /mnt/share rw,relatime shared:5 - nfs4 10.0.0.1:/srv/share rw,vers=4.2\n"
    "31 30 0:46 / /mnt/share/inner\\040dir rw - ext4 /dev/sdb rw\n").

with_table(Table, Fun) ->
    persistent_term:put(?MOUNTINFO, list_to_binary(Table)),
    try Fun() after persistent_term:erase(?MOUNTINFO) end.

mount_point_test() ->
    with_table(?TABLE, fun() ->
        ?assertEqual({ok, {"/mnt/share", <<"nfs4">>}}, mount_point("/mnt/share/a/b")),
        ?assertEqual({ok, {"/mnt/share", <<"nfs4">>}}, mount_point("/mnt/share")),
        ?assertEqual({ok, {"/mnt/share/inner dir", <<"ext4">>}}, mount_point("/mnt/share/inner dir/x")),
        ?assertEqual({ok, {"/", <<"ext4">>}}, mount_point("/mnt/sharex")),
        ?assertEqual({ok, {"/", <<"ext4">>}}, mount_point("/srv"))
    end).

%% @doc Both halves fail closed: the right mount without the marker, and the
%% marker on a directory whose mount is local disk.
proof_test() ->
    Dir = "/tmp/hb-share-test-" ++ integer_to_list(erlang:unique_integer([positive])),
    Sub = filename:join(Dir, "node/irreplaceable"),
    ok = filelib:ensure_dir(filename:join(Sub, "x")),
    Nfs = "22 1 0:21 / / rw - ext4 /dev/md2 rw\n30 22 0:45 / " ++ Dir ++ " rw - nfs4 s:/x rw\n",
    Local = "22 1 0:21 / / rw - ext4 /dev/md2 rw\n",
    Cfg = config(#{}),
    with_table(Nfs, fun() ->
        ?assertMatch({error, {no_marker, _}}, proof(Sub, Cfg)),
        ok = file:write_file(filename:join(Dir, ?MARKER), <<>>),
        ?assertEqual(ok, proof(Sub, Cfg)),
        ?assertEqual(ok, mounted(Sub, Cfg))
    end),
    with_table(Local, fun() ->
        ?assertMatch({error, {not_share, #{ fstype := <<"ext4">> }}}, proof(Sub, Cfg)),
        ?assertMatch({error, {not_share, _}}, mounted(Sub, Cfg)),
        % `any' skips the mount, never the marker.
        ?assertEqual(ok, proof(Sub, config(#{ <<"share-fstypes">> => <<"any">> }))),
        ok = file:delete(filename:join(Dir, ?MARKER)),
        ?assertMatch({error, {no_marker, _}}, proof(Sub, config(#{ <<"share-fstypes">> => <<"any">> })))
    end),
    os:cmd("rm -rf " ++ Dir).

config_test() ->
    ?assertEqual([<<"nfs">>, <<"nfs4">>], maps:get(fstypes, config(#{}))),
    ?assertEqual(any, maps:get(fstypes, config(#{ <<"share-fstypes">> => <<"any">> }))),
    ?assertEqual([<<"nfs4">>, <<"cifs">>], maps:get(fstypes, config(#{ <<"share-fstypes">> => <<"nfs4, cifs">> }))).
