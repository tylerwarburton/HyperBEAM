%%% @doc Which schedules this node archives to Arweave, and how far each is
%%% mined. One definition, read by the uploader that archives a schedule
%%% (`dev_scheduler_uploader') and by the cold tier, which deletes a slot
%%% locally only once every tier that should hold it does (`hb_store_cold').
%%%
%%% A node archives a process when it publishes (`scheduler-publish-remote')
%%% and the process is on `scheduler-upload-processes' (`full'), on
%%% `scheduler-fingerprint-processes', or joined the archived set as a sender
%%% (`fingerprint-joined/<pid>'; both `fingerprint'). Its progress rows live in
%%% the scheduler's store under `~scheduler@1.0/<kind>/<pid>'.
-module(hb_archive).
-export([mode/2, archives/2, confirmed/2, store/1, progress_path/2, joined_path/1]).

%% @doc `full', `fingerprint' or `none': how this node archives `ProcID'.
%% A process on both lists is archived whole; one that joined and is on
%% neither, by fingerprint.
mode(ProcID, Opts) ->
    Listed = fun(Key) ->
        lists:member(hb_util:human_id(ProcID),
            hb_util:list_option(hb_opts:get(Key, [], Opts), Opts))
    end,
    case {Listed(scheduler_upload_processes), Listed(scheduler_fingerprint_processes)} of
        {true, _} -> full;
        {false, true} -> fingerprint;
        _ ->
            case hb_store:read(store(Opts),
                    #{ <<"read">> => joined_path(ProcID), <<"exact">> => true }, Opts) of
                {ok, _} -> fingerprint;
                _ -> none
            end
    end.

%% @doc Whether this node's uploader archives `ProcID': it publishes, and the
%% process has a mode.
archives(ProcID, Opts) ->
    hb_opts:get(scheduler_publish_remote, true, Opts) =/= false
        andalso mode(ProcID, Opts) =/= none.

%% @doc The highest slot below which (and at which) every slot of `ProcID' is
%% mined to the configured depth, or -1.
confirmed(ProcID, Opts) ->
    case hb_store:read(store(Opts),
            #{ <<"read">> => progress_path(ProcID, <<"confirmed">>), <<"exact">> => true }, Opts) of
        {ok, Slot} -> hb_util:int(Slot);
        _ -> -1
    end.

%% @doc The scheduler's store, where the progress rows are.
store(Opts) ->
    hb_opts:get(scheduler_store, hb_opts:get(store, no_viable_store, Opts), Opts).

progress_path(ProcID, Kind) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, Kind, hb_util:human_id(ProcID)]).

joined_path(ProcID) ->
    hb_path:to_binary([<<"~scheduler@1.0">>, <<"fingerprint-joined">>, hb_util:human_id(ProcID)]).
