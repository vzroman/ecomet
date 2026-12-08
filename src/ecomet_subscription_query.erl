

-module(ecomet_subscription_query).

-include("ecomet.hrl").
-include("ecomet_subscription.hrl").

-define(S_INDEX,ecomet_subscriptions_index).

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
  find/1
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

-record(init_query,{
  key,
  index,
  conditions,
  subs,
  pid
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
      gen_server:cast(?MODULE, {subscribe, Subscription}),
      ok;
    _->
      throw(subscriptions_off)
  end.

unsubscribe(Client, SubsID)->
  gen_server:cast(?MODULE, {unsubscribe, Client, SubsID}),
  ok.

%%=================================================================
%%        Transaction API
%%=================================================================
% Return unique candidate query references for a create or update commit in any order.
% The object worker checks the full query conditions.
find(Log)->
  case try ets:first(?S_INDEX) catch _:_-> '$end_of_table' end of
    '$end_of_table' -> [];
    _ -> scan(Log)
  end.

scan(#{action := create, db := DB, tags := Mask})->
  Match = fun(And, Not)-> bitmap_search(Mask, And, Not) end,
  scan(Mask, DB, Match);
scan(#{action := update, db := DB, tags := {TAdd, TOld, TDel}})->
  TNewMask = ?SET_OR( TAdd, TOld ),
  TOldMask = ?SET_OR( TDel, TOld ),
  TMask = ?SET_OR( TNewMask, TDel ),
  Match = fun(And, Not)-> bitmap_search(TMask, TOldMask, TNewMask, And, Not) end,
  scan(TMask, DB, Match).

scan(Mask, DB, Match)->
  maps:keys(leap(gb_sets:to_list(Mask), index_dbs(DB), Match, #{})).

index_dbs(DB)->
  Tags = ecomet_schema:get_db_tags( DB ),
  ordsets:from_list([DB|Tags]).

leap([Tag|Rest], IndexDBs, Match, Acc)->
  % The probe sorts immediately before the row for this tag.
  case ets:next(?S_INDEX, {tag, Tag, 0}) of
    '$end_of_table' ->
      Acc;
    {tag, Next, 1} when Tag == Next ->
      leap(Rest, IndexDBs, Match, hit(Next, IndexDBs, Match, Acc));
    {tag, Next, 1} ->
      skip(Rest, Next, IndexDBs, Match, Acc)
  end;
leap([], _IndexDBs, _Match, Acc)->
  Acc.

skip([Tag|Rest], Next, IndexDBs, Match, Acc) when Tag < Next ->
  skip(Rest, Next, IndexDBs, Match, Acc);
skip([Tag|Rest], Next, IndexDBs, Match, Acc) when Tag == Next ->
  leap(Rest, IndexDBs, Match, hit(Next, IndexDBs, Match, Acc));
skip(Rest, _Next, IndexDBs, Match, Acc)->
  leap(Rest, IndexDBs, Match, Acc).

hit(Tag, IndexDBs, Match, Acc)->
  case ets:lookup(?S_INDEX, {tag, Tag, 1}) of
    [{_, Indexes}]->
      maps:fold(
        fun(#index{'&' = And, '!' = Not, db = DBs}, Queries, TagAcc)->
          case Match(And, Not) andalso
               (DBs =:= '*' orelse ordsets:intersection(IndexDBs, DBs) =/= []) of
            true -> maps:merge(TagAcc, Queries);
            false -> TagAcc
          end
        end,
        Acc,
        Indexes
      );
    []->
      % The query server removed the row after the probe.
      Acc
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
    ordered_set,
    {read_concurrency, true},
    {write_concurrency, auto}
  ]),

  {ok, #state{
    queries = #{},
    key2ref = #{},
    clients = #{}
  }}.

%%===================================================================
%% OTP generic server callbacks
%%===================================================================
handle_call(Request, From, State) ->
  ?LOGWARNING("unexpected call request ~p from ~p", [Request, From]),
  {reply, {error, not_supported}, State}.

handle_cast({subscribe, Subscription}, State0) ->
  try
    State = add_subscription(Subscription, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("add object subscription error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast({init_query, Ref, InitSet}, State0) ->
  try
    State = start_query(Ref, InitSet, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("~p start query error: ~p, stack ~p",[Ref,E,S]),
      {noreply, State0}
  end;

handle_cast({unsubscribe, Client, SubsID}, State0) ->
  try
    State = remove_subscription(Client, SubsID, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
      {noreply, State0}
  end;

handle_cast(Request,State) ->
  ?LOGWARNING("unexpected cast request ~p", [Request]),
  {noreply, State}.

handle_info({'DOWN', _Ref, process, Client, _Reason}, State0) ->
  try
    State = destroy_client(Client, State0),
    {noreply, State}
  catch
    _:E:S->
      ?LOGERROR("remove object subscription error: ~p, stack ~p",[E,S]),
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
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID
    },
    State0 = #state{
      queries = Queries0
    }
)->

  Query =
    case maps:get(Ref, Queries0) of
      Query0 = #query{
        count = Count0
      } ->
        % Add new subscription to the existing query
        ecomet_subscription_object:add_query_client(Ref, Subscription),
        Query0#query{
          count = Count0 + 1
        };
      Query0 = #init_query{
        subs = Subs0
      } ->
        % The query has no initial set yet, the subscription waits for it
        Subs = Subs0#{
          {ClientID, SubsID} => Subscription
        },
        Query0#init_query{
          subs = Subs
        }
    end,

  Queries = Queries0#{
    Ref => Query
  },

  State0#state{
    queries = Queries
  }.

init_query(
    Key,
    Subscription = #subscribe{
      client = ClientID,
      id = SubsID,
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

  build_index(Index, Ref),

  % Prepare initial set. The index is already built, the workers keep
  % the objects committed in the meantime until the query is started
  Self = self(),
  PID = spawn_link(fun()->
    Set = ecomet_query:system(DBs,rs,Conditions0),
    InitSet = ecomet_subscription_object:group_by_workers(Set),
    gen_server:cast(Self, {init_query, Ref, InitSet})
  end),

  Query = #init_query{
    key = Key,
    index = Index,
    conditions = Conditions,
    subs = #{
      {ClientID, SubsID} => Subscription
    },
    pid = PID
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
  }.

start_query(
    Ref,
    InitSet,
    State0 = #state{
      queries = Queries0
    }
)->
  case Queries0 of
    #{
      Ref := #init_query{
        key = Key,
        index = Index,
        conditions = Conditions,
        subs = Subs
      }
    } ->
      % Only the subscriptions that are still waiting reach the workers
      [Subscription0 | Rest] = maps:values(Subs),
      Subscription = Subscription0#subscribe{
        conditions = Conditions
      },

      ecomet_subscription_object:init_query(Ref, Subscription, InitSet),
      [ecomet_subscription_object:add_query_client(Ref, S) || S <- Rest],

      Query = #query{
        key = Key,
        count = map_size(Subs),
        index = Index
      },

      Queries = Queries0#{
        Ref => Query
      },

      State0#state{
        queries = Queries
      };
    _->
      % The query was cancelled when the initial set was already sent
      State0
  end.

cancel_query(
    Ref,
    #init_query{
      key = Key,
      index = Index,
      pid = PID
    },
    State0 = #state{
      key2ref = Key2Ref0,
      queries = Queries0
    }
)->
  destroy_index(Index, Ref),

  unlink(PID),
  exit(PID, kill),

  % The workers keep the objects committed since the index was built
  ecomet_subscription_object:cancel_query(Ref),

  State0#state{
    queries = maps:remove(Ref, Queries0),
    key2ref = maps:remove(Key, Key2Ref0)
  }.

remove_query_client(
    ClientID,
    SubsID,
    State0 = #state{
      clients = Clients,
      queries = Queries
    }
)->

  Ref = sub2ref(ClientID, SubsID, Clients),
  if
    is_reference( Ref ) ->
      remove_query_client(Ref, maps:get(Ref, Queries), ClientID, SubsID, State0);
    true ->
      State0
  end.

remove_query_client(
    Ref,
    Query0 = #query{
      key = Key,
      count = Count0,
      index = Index
    },
    ClientID,
    SubsID,
    State0 = #state{
      key2ref = Key2Ref0,
      queries = Queries0
    }
)->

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
remove_query_client(
    Ref,
    Query0 = #init_query{
      subs = Subs0
    },
    ClientID,
    SubsID,
    State0 = #state{
      queries = Queries0
    }
)->

  % The workers don't know the subscription yet, it only waits for the initial set
  Subs = maps:remove({ClientID, SubsID}, Subs0),
  if
    map_size(Subs) > 0 ->
      Query = Query0#init_query{
        subs = Subs
      },
      Queries = Queries0#{
        Ref => Query
      },
      State0#state{
        queries = Queries
      };
    true ->
      cancel_query(Ref, Query0, State0)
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
      clients = Clients
    }
)->
  case Clients of
    #{
      ClientID := #client{
        subs = Subs
      }
    } ->
      lists:foldl(
        fun(SubsID, Acc)->
          remove_subscription(ClientID, SubsID, Acc)
        end,
        State0,
        maps:keys(Subs)
      );
    _->
      State0
  end.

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

build_index([#index{tag = Tag}=Index|Rest], Ref)->
  Key = {tag, Tag, 1},
  case ets:lookup(?S_INDEX, Key) of
    [{_, Indexes}]->
      Subscribers = maps:get(Index, Indexes, #{}),
      ets:insert(?S_INDEX, {Key, Indexes#{ Index => Subscribers#{ Ref => true } }});
    []->
      ets:insert(?S_INDEX, {Key, #{ Index => #{ Ref => true } }})
  end,
  build_index(Rest, Ref);
build_index([], _Ref)->
  ok.

destroy_index([#index{tag = Tag}=Index|Rest], Ref)->
  Key = {tag, Tag, 1},
  case ets:lookup(?S_INDEX, Key) of
    [{_, #{Index := Subscribers} = Indexes}]->
      Remaining = maps:remove(Ref, Subscribers),
      if
        map_size(Remaining) > 0 ->
          ets:insert(?S_INDEX, {Key, Indexes#{ Index => Remaining }});
        map_size(Indexes) =:= 1 ->
          ets:delete(?S_INDEX, Key);
        true ->
          ets:insert(?S_INDEX, {Key, maps:remove(Index, Indexes)})
      end;
    [{_, Indexes}] when map_size(Indexes) =:= 0 ->
      ets:delete(?S_INDEX, Key);
    _->
      ok
  end,
  destroy_index(Rest, Ref);
destroy_index([], _Ref)->
  ok.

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
