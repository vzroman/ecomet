

-module(ecomet_subscription_query).

-include("ecomet.hrl").
-include("ecomet_subscription.hrl").

-define(CALL_TIMEOUT, infinity).
-define(S_INDEX,ecomet_subscriptions_index).
-define(S_GLOBAL, ecomet_subscriptions_global).
-define(GLOBAL_SNAPSHOT_VERSION, {snapshot, version}).
-define(GLOBAL_SNAPSHOT_DATA, {snapshot, data}).

%%=================================================================
%%        API
%%=================================================================
-export([
  subscribe/1,
  unsubscribe/2
]).

%%=================================================================
%%        Transaction API
%%=================================================================
-export([
  find/2
]).

%%=================================================================
%%        Global index sync API
%%=================================================================
-export([
  global_snapshot_version/0,
  global_snapshot_data/0
]).

%%=================================================================
%%        OTP API
%%=================================================================
-export([
  start_link/0,
  init/1,
  handle_call/3,
  handle_cast/2,
  handle_info/2,
  terminate/2,
  code_change/3
]).

-record(state,{
  queries,
  key2ref,
  clients
}).

-record(query,{
  key,
  count,
  index
}).

-record(client,{
  monitor_ref,
  subs
}).

-record(index,{
  tag,
  '&',
  '!',
  db
}).

-define(key(S),#query_id{
  dbs = S#subscribe.dbs,
  fields = S#subscribe.deps,
  conditions = S#subscribe.conditions
}).

%%=================================================================
%%        API
%%=================================================================
subscribe(Subscription=#subscribe{ })->
  case whereis(?MODULE) of
    PID when is_pid(PID) ->
      case gen_server:call(?MODULE, Subscription, ?CALL_TIMEOUT) of
        ok -> ok;
        {error, Error} -> throw(Error)
      end;
    _->
      throw(subscriptions_off)
  end.

unsubscribe(Client, SubsID)->
  gen_server:cast(?MODULE, {unsubscribe, Client, SubsID}),
  ok.

%%=================================================================
%%        Global index sync API
%%=================================================================
global_snapshot_version()->
  [{_, Version}] = ets:lookup(?S_GLOBAL, ?GLOBAL_SNAPSHOT_VERSION),
  Version.

global_snapshot_data()->
  [{_, Snapshot}] = ets:lookup(?S_GLOBAL, ?GLOBAL_SNAPSHOT_DATA),
  Snapshot.

%%=================================================================
%%        Transaction API
%%=================================================================
find(
    #{
      action := create,
      db := DB,
      tags := Tags
    },
    Global
)->
  case Global of
    ?EMPTY_SET->
      [];
    Global->
      IndexDBs = index_dbs( DB ),
      light_search(Global, IndexDBs, Tags)
  end;

find(
    #{
      action := update,
      db := DB,
      tags := {TAdd, TOld, TDel}
    },
    Global
)->
  % Run the search of query subscriptions
  case Global of
    ?EMPTY_SET->
      [];
    Global->
      TNewMask = ?SET_OR( TAdd, TOld ),
      TOldMask = ?SET_OR( TDel, TOld ),
      TMask = ?SET_OR( TNewMask, TDel ),
      IndexDBs = index_dbs( DB ),
      search(Global, IndexDBs, TMask, TNewMask, TOldMask)
  end.

index_dbs(DB)->
  Tags = ecomet_schema:get_db_tags( DB ),
  ordsets:from_list([DB|Tags]).

light_search(Global, IndexDBs, Mask )->
  case ?SET_AND(Mask,Global) of
    ?EMPTY_SET ->
      [];
    XTags->
      ?SET_FOLD(
        fun(Tag, Acc)->
          case ets:lookup(?S_INDEX,{tag,Tag}) of
            [{_,Indexes}]->
              maps:fold(
                fun(#index{'&' = And,'!' = Not, db = DBs}, Queries, TagAcc)->
                  case bitmap_search(Mask, And, Not) of
                    true ->
                      IsDB = DBs=:='*' orelse (ordsets:intersection( IndexDBs, DBs ) =/= []),
                      if
                        IsDB ->
                          ordsets:union( TagAcc, Queries );
                        true->
                          TagAcc
                      end;
                    false ->
                      TagAcc
                  end
                end,
                Acc,
                Indexes
              );
            []->
              Acc
          end
        end,
        _Acc = [],
        XTags
      )
  end.

search(Global, IndexDBs, TMask, TNewMask, TOldMask)->
  case ?SET_AND(TMask,Global) of
    ?EMPTY_SET ->
      [];
    XTags->
      ?SET_FOLD(
        fun(Tag, Acc)->
          case ets:lookup(?S_INDEX,{tag,Tag}) of
            [{_,Indexes}]->
              maps:fold(
                fun(#index{'&' = And,'!' = Not, db = DBs}, Queries, TagAcc)->
                  case bitmap_search(TMask, TOldMask, TNewMask, And, Not) of
                    true ->
                      IsDB = DBs =:= '*' orelse (ordsets:intersection( IndexDBs, DBs ) =/= []),
                      if
                        IsDB ->
                          ordsets:union( TagAcc, Queries );
                        true ->
                          TagAcc
                      end;
                    false ->
                      TagAcc
                  end
                end,
                Acc,
                Indexes
              );
            []->
               Acc
          end
        end,
        _Acc = [],
        XTags
      )
  end.

bitmap_search(Mask, And, Not) ->
  case ?SET_IS_SUBSET( And, Mask ) of
    true->
      ?SET_IS_DISJOINT(Mask, Not);
    _->
      false
  end.

bitmap_search(Mask, TOldMask, TNewMask, And, Not) ->
  case ?SET_IS_SUBSET( And, Mask ) of
    true->
      case ?SET_IS_DISJOINT(Mask, Not) of
        true -> true;
        _ when TOldMask =:= ?EMPTY_SET ; TNewMask =:= ?EMPTY_SET ->
          % The object is either created or deleted
          false;
        _ ->
          case ?SET_IS_DISJOINT(TOldMask, Not) of
            true ->
              % The previous object satisfied to the NOT
              true;
            _ ->
              % The previous object didn't satisfy to the NOT
              case ?SET_IS_DISJOINT(TNewMask, Not) of
                true ->
                  % The actual object satisfies
                  true;
                _ ->
                  % The actual object don't satisfy also
                  false
              end
          end
      end;
    _-> false
  end.

%%=================================================================
%%        OTP
%%=================================================================
start_link()->
  gen_server:start_link({local,?MODULE}, ?MODULE, [], [{spawn_opt,[{message_queue_data, off_heap}]}]).


init([]) ->

  % Prepare the storage for index
  ets:new(?S_INDEX,[
    named_table,
    protected,
    set,
    {read_concurrency, true},
    {write_concurrency,true}
  ]),

  ets:new(?S_GLOBAL,[
    named_table,
    protected,
    ordered_set,
    {read_concurrency, true},
    {write_concurrency,true}
  ]),

  ets:insert(?S_GLOBAL, [
    {?GLOBAL_SNAPSHOT_VERSION, 0},
    {?GLOBAL_SNAPSHOT_DATA, {0,?EMPTY_SET}}
  ]),

  {ok, #state{
    queries = #{},
    key2ref = #{},
    clients = #{}
  }}.

%%===================================================================
%% OTP generic server callbacks
%%===================================================================
handle_call(#subscribe{} = Subscription, _From, State0) ->
  try
    TS0 = erlang:system_time(millisecond),
    ?LOGINFO("DEBUG: subscribe ~p",[Subscription]),
    State = add_subscription(Subscription, State0),
    ?LOGINFO("DEBUG: duration: ~p, subscribe ~p",[erlang:system_time(millisecond) - TS0, Subscription]),
    {reply, ok, State}
  catch
    _:E:S->
      ?LOGERROR("add object subscription error: ~p, stack ~p",[E,S]),
      {reply, {error, E}, State0}
  end;
handle_call(Request, From, State) ->
  ?LOGWARNING("unexpected call request ~p from ~p", [Request, From]),
  {reply, ok, State}.

handle_cast({unsubscribe, Client, SubsID}, State0) ->
  try
    TS0 = erlang:system_time(millisecond),
    ?LOGINFO("DEBUG: unsubscribe ~p",[{Client, SubsID}]),
    State = remove_subscription(Client, SubsID, State0),
    global_update(),
    ?LOGINFO("DEBUG: duration: ~p, unsubscribe ~p",[erlang:system_time(millisecond) - TS0, {Client, SubsID}]),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
      global_reset_update(),
      {noreply, State0}
  end;

handle_cast(Request,State) ->
  ?LOGWARNING("unexpected cast request ~p", [Request]),
  {noreply, State}.

handle_info({'DOWN', _Ref, process, Client, _Reason}, State0) ->
  try
    TS0 = erlang:system_time(millisecond),
    ?LOGINFO("DEBUG: down ~p",[Client]),
    State = destroy_client(Client, State0),
    global_update(),
    ?LOGINFO("DEBUG: duration: ~p, down ~p",[erlang:system_time(millisecond) - TS0, Client]),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
      global_reset_update(),
      {noreply, State0}
  end;

handle_info(Info, State) ->
  ?LOGWARNING("unexpected info event ~p", [Info]),
  {noreply, State}.

terminate(_Reason, _State) ->
  ok.

code_change(_OldVsn, State, _Extra) ->
  {ok, State}.


%-------------------------------------------------------------------
%  Add new subscription
%-------------------------------------------------------------------
add_subscription(
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      clients = Clients
    }
)->

  State =
    case Clients of
      #{
        ClientID := #client{
          subs = #{
            SubsID := _
          }
        }
      } ->
        throw({not_unique_subscription, SubsID});
      _->
        State1 = add_query_client(Subscription, State0),
        add_client(Subscription, State1)
    end,

  State.

remove_subscription(
    ClientID,
    SubsID,
    State0
)->

  State1 = remove_query_client(ClientID, SubsID, State0),
  State = remove_client(ClientID, SubsID, State1),

  State.

add_query_client(
    Subscription,
    State0 = #state{
      key2ref = Key2Ref
    }
)->
  Key = ?key(Subscription),
  case Key2Ref of
    #{Key := Ref} ->
      add_query_client(Ref, Subscription, State0);
    _->
      init_query(Key, Subscription, State0)
  end.

add_query_client(
    Ref,
    Subscription,
    State0 = #state{
      queries = Queries0
    }
)->

  % Add new subscription to the existing query
  Query0 = #query{
    count = Count0
  } = maps:get(Ref, Queries0),

  Query = Query0#query{
    count = Count0 + 1
  },
  Queries = Queries0#{
    Ref => Query
  },

  ecomet_subscription_object:add_query_client(Ref, Subscription),

  State0#state{
    queries = Queries
  }.

init_query(
    Key,
    Subscription0 = #subscribe{
      conditions = Conditions0,
      dbs = DBs
    },
    State0 = #state{
      key2ref = Key2Ref0,
      queries = Queries0
    }
)->
  %-------Create new query---------------------
  Ref = make_ref(),

  Conditions = compile_conditions( Conditions0 ),

  % Prepare query index
  Tags = ecomet_resultset:subscription_prepare( Conditions ),
  IndexDBs =
    if
      is_list( DBs )-> ordsets:from_list(DBs);
      true -> DBs
    end,
  Index = compile_index( Tags, IndexDBs ),

  try
    build_index(Index, Ref),
    global_update(),

    % Prepare initial set
    InitSet = ecomet_query:system(DBs,rs,Conditions0),
    Subscription = Subscription0#subscribe{
      conditions = Conditions
    },

    ecomet_subscription_object:init_query(Ref, Subscription, InitSet),

    Query = #query{
      key = Key,
      count = 1,
      index = Index
    },

    Queries = Queries0#{
      Ref => Query
    },

    Key2Ref = Key2Ref0#{
      Key => Ref
    },

    State0#state{
      key2ref = Key2Ref,
      queries = Queries
    }
  catch
    Class:Reason:Stack ->
      catch destroy_index(Index, Ref),
      global_update(),
      erlang:raise(Class, Reason, Stack)
  end.

remove_query_client(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients,
      key2ref = Key2Ref0,
      queries = Queries0
    }
)->

  Ref = sub2ref(ClientID, SubsID, Clients),
  if
    is_reference( Ref ) ->
      Query0= #query{
        key = Key,
        count = Count0,
        index = Index
      } = maps:get(Ref, Queries0),

      Count = Count0 - 1,
      Queries =
        if
          Count > 0->
            Query = Query0#query{
              count = Count
            },
            Queries0#{
              Ref => Query
            };
          true ->
            destroy_index(Index, Ref),
            maps:remove(Ref, Queries0)
        end,

      Key2Ref =
        case maps:is_key(Ref, Queries) of
          true -> Key2Ref0;
          _-> maps:remove(Key, Key2Ref0)
        end,

      ecomet_subscription_object:remove_query_client(Ref, ClientID, SubsID),

      State0#state{
        queries = Queries,
        key2ref = Key2Ref
      };

    true ->
      State0
  end.

add_client(
    Subscription = #subscribe{
      client = ClientID
    },
    State = #state{
      clients = Clients
    }
)->

  case maps:is_key(ClientID, Clients) of
    true ->
      add_client_sub(Subscription, State);
    _->
      init_client(Subscription, State)
  end.

add_client_sub(
    Subscription=#subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      key2ref = Key2Ref,
      clients = Clients0
    }
)->


  Ref = maps:get(?key(Subscription), Key2Ref),
  % Add new subscription to the existing client
  Client0 = #client{
    subs = Subs0
  } = maps:get(ClientID, Clients0),

  Subs = Subs0#{
    SubsID => Ref
  },
  Client = Client0#client{
    subs = Subs
  },

  Clients = Clients0#{
    ClientID => Client
  },

  State0#state{
    clients = Clients
  }.

init_client(
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      key2ref = Key2Ref,
      clients = Clients0
    }
)->
  % Add new client
  Ref = maps:get(?key(Subscription), Key2Ref),
  Subs = #{
    SubsID => Ref
  },

  MonitorRef = erlang:monitor(process, ClientID),

  Client = #client{
    monitor_ref = MonitorRef,
    subs = Subs
  },

  Clients = Clients0#{
    ClientID => Client
  },

  State0#state{
    clients = Clients
  }.

remove_client(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients0
    }
)->
  maybe
    #{
      ClientID := Client0 =#client{
        monitor_ref = MonitorRef,
        subs = Subs0
      }
    } ?= Clients0,
    true ?= maps:is_key(SubsID, Subs0),

    Subs = maps:remove(SubsID, Subs0),
    Clients =
      if
        map_size(Subs) > 0->
          Client = Client0#client{
            subs = Subs
          },
          Clients0#{
            ClientID => Client
          };
        true ->
          erlang:demonitor(MonitorRef),
          maps:remove(ClientID, Clients0)
      end,

    State0#state{
      clients = Clients
    }
  else
    _->
      State0
  end.

destroy_client(
    ClientID,
    State0 = #state{
      clients = Clients0
    }
)->
  case Clients0 of
    #{
      ClientID := #client{
        subs = Subs
      }
    } ->
      State = remove_client_queries(ClientID, Subs, State0),

      Clients = maps:remove(ClientID, Clients0),

      State#state{
        clients = Clients
      };
    _->
      State0
  end.

remove_client_queries(
    ClientID,
    Subs,
    State0 = #state{
      key2ref = Key2Ref0,
      queries = Queries0
    }
)->

  % Group the client subscriptions by queries
  RefCounts =
    maps:fold(
      fun(_SubsID, Ref, Acc)->
        Count = maps:get(Ref, Acc, 0),
        Acc#{
          Ref => Count + 1
        }
      end,
      #{},
      Subs
    ),

  % Remove the client subscriptions from the queries,
  % the queries left without subscriptions are destroyed
  {Queries, Destroy} =
    maps:fold(
      fun(Ref, RefCount, {QueriesAcc, DestroyAcc})->
        Query0 = #query{
          count = Count0
        } = maps:get(Ref, QueriesAcc),

        Count = Count0 - RefCount,
        if
          Count > 0->
            Query = Query0#query{
              count = Count
            },
            {QueriesAcc#{ Ref => Query }, DestroyAcc};
          true ->
            {maps:remove(Ref, QueriesAcc), [{Ref, Query0}|DestroyAcc]}
        end
      end,
      {Queries0, []},
      RefCounts
    ),

  destroy_index([{Ref, Index} || {Ref, #query{index = Index}} <- Destroy]),

  Key2Ref = maps:without([Key || {_Ref, #query{key = Key}} <- Destroy], Key2Ref0),

  ecomet_subscription_object:destroy_query_client(ClientID, maps:keys(RefCounts)),

  State0#state{
    queries = Queries,
    key2ref = Key2Ref
  }.

%%------------------------------------------------------------
%%  Search engine
%%------------------------------------------------------------
compile_conditions({<<".pattern">>,'=',PatternID})->
  Patterns = [PatternID|ecomet_pattern:get_children_recursive(PatternID)],
  {'OR',[{<<".pattern">>,':=',P}||P<-Patterns]};
compile_conditions({<<".path">>,'=',Path})->
  {<<".oid">>,'=',?OID(Path)};
compile_conditions({'AND',Conditions})->
  {'AND',[ compile_conditions(C) || C <- Conditions ]};
compile_conditions({'OR',Conditions})->
  {'OR',[ compile_conditions(C) || C <- Conditions ]};
compile_conditions({'ANDNOT',C1,C2})->
  {'ANDNOT',compile_conditions(C1),compile_conditions(C2)};
compile_conditions(Condition)->
  Condition.

compile_index([{[Tag|_]=And,Not}|Rest], DBs)->
  [#index{
    tag = Tag,
    '&' = ?NEW_SET(And),
    '!'= ?NEW_SET(Not),
    db = DBs } | compile_index( Rest, DBs ) ];
compile_index([], _DBs)->
  [].

build_index([#index{tag = Tag}=Index|Rest], ID)->
  case ets:lookup(?S_INDEX,{tag,Tag}) of
    [{_,Indexes}]->
      case Indexes of
        #{Index := Subscribers} ->
          ets:insert(?S_INDEX,{ {tag,Tag}, Indexes#{ Index => ordsets:add_element(ID,Subscribers) }});
        _->
          ets:insert(?S_INDEX,{ {tag,Tag}, Indexes#{ Index => [ID] }})
      end;
    []->
      ets:insert(?S_INDEX,{ {tag,Tag}, #{ Index => [ID] }}),
      global_set(Tag)
  end,
  build_index(Rest, ID);
build_index([], _ID)->
  ok.

destroy_index(Index, ID)->
  destroy_index([{ID, Index}]).

destroy_index(QueriesIndex)->
  % Group the index entries by tags to update each tag once
  ByTag = group_index(QueriesIndex, #{}),
  maps:foreach(
    fun(Tag, Removes)->
      destroy_tag_index(Tag, Removes)
    end,
    ByTag
  ).

group_index([{ID, QueryIndex}|Rest], Acc0)->
  Acc =
    lists:foldl(
      fun(#index{tag = Tag}=Index, TagAcc)->
        Removes = maps:get(Tag, TagAcc, []),
        TagAcc#{
          Tag => [{Index, ID}|Removes]
        }
      end,
      Acc0,
      QueryIndex
    ),
  group_index(Rest, Acc);
group_index([], Acc)->
  Acc.

destroy_tag_index(Tag, Removes)->
  case ets:lookup(?S_INDEX,{tag,Tag}) of
    [{_,Indexes0}]->
      Indexes =
        lists:foldl(
          fun({Index, ID}, Acc)->
            case Acc of
              #{Index := Subscribers}->
                case ordsets:del_element( ID, Subscribers ) of
                  [] ->
                    maps:remove(Index, Acc);
                  Subscribers1->
                    Acc#{ Index => Subscribers1 }
                end;
              _->
                Acc
            end
          end,
          Indexes0,
          Removes
        ),
      case maps:size( Indexes ) of
        0 ->
          ets:delete(?S_INDEX,{tag,Tag}),
          global_reset( Tag );
        _->
          ets:insert(?S_INDEX, { {tag,Tag}, Indexes })
      end;
    []->
      global_reset(Tag)
  end.

global_set(Tag)->
  ets:insert(?S_GLOBAL, {{'@tag', Tag}, true}).

global_reset(Tag)->
  ets:insert(?S_GLOBAL, {{'@tag', Tag}, false}).

global_update()->
  case global_tags(ets:first_lookup(?S_GLOBAL),{[],[]}) of
    {[],[]}->
      ok;
    {Add, Del}->
      AddSet = ?NEW_SET(Add),
      DelSet = ?NEW_SET(Del),
      {Version0, Global0} = global_snapshot_data(),
      Global = ?SET_ANDNOT(
        ?SET_OR(Global0,AddSet),
        DelSet
      ),
      Version = Version0 + 1,
      ets:insert(?S_GLOBAL, [
        {?GLOBAL_SNAPSHOT_VERSION, Version},
        {?GLOBAL_SNAPSHOT_DATA, {Version,Global}}
      ]),
      ecomet_subscription_object:global_update({AddSet,DelSet}, Version)
  end.

global_tags({{'@tag',Tag}=Key,[{_,true}]}, {Add,Del})->
  ets:delete(?S_GLOBAL,Key),
  global_tags(ets:next_lookup(?S_GLOBAL, Key),{[Tag|Add],Del});
global_tags({{'@tag',Tag}=Key,[{_,false}]}, {Add,Del})->
  ets:delete(?S_GLOBAL,Key),
  global_tags(ets:next_lookup(?S_GLOBAL, Key),{Add,[Tag|Del]});
global_tags(_, Acc)->
  Acc.

global_reset_update()->
  ets:select_delete(?S_GLOBAL,[{
    {{'@tag','_'},'_'},
    [],
    [true]
  }]).

%---------------------------------------------------------
% Utilities
%---------------------------------------------------------
sub2ref(ClientID, SubsID, Clients)->
  case Clients of
    #{
      ClientID := #client{
        subs = #{
          SubsID := Ref
        }
      }
    }->
      Ref;
    _->
      undefined
  end.
