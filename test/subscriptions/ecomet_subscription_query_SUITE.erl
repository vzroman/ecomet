
-module(ecomet_subscription_query_SUITE).

-include_lib("ecomet.hrl").
-include_lib("ecomet_test.hrl").
-include_lib("ecomet_subscription.hrl").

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

-define(S_INDEX,ecomet_subscriptions_index).
-define(key(S),#query_id{
  dbs = S#subscribe.dbs,
  fields = S#subscribe.deps,
  conditions = S#subscribe.conditions
}).

%% API
-export([
  all/0,
  groups/0,
  init_per_testcase/2,
  end_per_testcase/2,
  init_per_group/2,
  end_per_group/2,
  init_per_suite/1,
  end_per_suite/1
]).


-export([
  find_no_index_test/1,
  subscribe_off_test/1,
  transform_test/1,
  index_test/1,
  init_query_test/1,
  init_query_unsubscribe_test/1,
  init_query_cancel_test/1,
  init_query_client_down_test/1,
  query_get/3
]).


all()->
  [
    find_no_index_test,
    subscribe_off_test,
    transform_test,
    index_test,
    init_query_test,
    init_query_unsubscribe_test,
    init_query_cancel_test,
    init_query_client_down_test
  ].

groups()->
  [].

%% Init system storages
init_per_suite(Config)->
  Config.
end_per_suite(_Config)->
  ok.

init_per_group(_,Config)->
  Config.

end_per_group(_,_Config)->
  ok.

init_per_testcase(_,Config)->
  Config.

end_per_testcase(_,_Config)->
  catch gen_server:stop(ecomet_subscription_sup),
  catch meck:unload(),
  ok.

%--------------------------------------------------------------
% Set bit
%--------------------------------------------------------------
% The object workers are started before the query server, they can get a commit
% when the index is not created yet. There are no queries to find at this moment
find_no_index_test(_Config) ->

  ?assertEqual(undefined, whereis(ecomet_subscription_query)),
  ?assertEqual(undefined, ets:whereis(?S_INDEX)),

  Tags = ?NEW_SET([{<<"f1">>,<<"v1">>,simple}]),

  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => Tags
    },
    []
  ),

  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {Tags, ?EMPTY_SET, ?EMPTY_SET}
    },
    []
  ),

  ok.

% The subscriptions are off until the query server is started
subscribe_off_test(_Config) ->

  ?assertEqual(undefined, whereis(ecomet_subscription_query)),

  ?assertThrow(
    subscriptions_off,
    ecomet_subscription_query:subscribe(#subscribe{
      id = id1,
      client = self(),
      dbs = [db1],
      read = fun maps:with/2,
      deps = [<<"f1">>,<<"f2">>],
      conditions = {<<"f1">>,'=', value1},
      params = #{
        stateless => false,
        no_feedback => false
      }
    })
  ),

  ok.

transform_test(_Config) ->


  meck:new(ecomet_query, [passthrough]),
  meck:expect(ecomet_query, system, fun ?MODULE:query_get/3),
  mock_schema_subscribe(),

  {ok, _} = ecomet_subscription_sup:start_link(),
  QueryServer = whereis(ecomet_subscription_query),
  State0 = sys:get_state(QueryServer),
  ?assertEqual(
    #state{
      queries = #{},
      key2ref = #{},
      clients = #{}
    },
    State0
  ),

  %---------------First subscription----------------------------
  Client1 = spawn(
    fun()->
      timer:sleep(infinity)
    end
  ),

  Conditions1 = {<<"f1">>,'=', value1},
  Read = fun maps:with/2,
  Subscribe1 = #subscribe{
    id = id1,
    client = Client1,
    dbs = [db1],
    read = Read,
    deps = [<<"f1">>,<<"f2">>],
    conditions = Conditions1,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },
  Key1 = ?key(Subscribe1),

  ok = ecomet_subscription_query:subscribe(Subscribe1),
  wait_queries(),

  State1 = sys:get_state(QueryServer),
  ?LOGDEBUG("State1 ~p",[State1]),

  #state{
    queries = Queries1,
    key2ref = KeyRef1,
    clients = Clients1
  } = State1,

  #{Key1 := Ref1} = KeyRef1,

  ?assertEqual(
    #{Key1 => Ref1},
    KeyRef1
  ),
  #{
    Ref1 := Query1 = #query{
      key = Key1,
      count = 1,
      index = _
    }
  }= Queries1,

  ?assertEqual(
    #{ Ref1 => Query1},
    Queries1
  ),

  #{
    Client1 := C1 = #client{
      monitor_ref = Client1MRef
    }
  } = Clients1,
  ?assertEqual(
    #{
      Client1 => #client{
        monitor_ref = Client1MRef,
        subs = #{
          id1 => Ref1
        }
      }
    },
    Clients1
  ),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client1}, Monitors1)),

  %---------------Second subscription----------------------------
  Client2 = spawn(
    fun()->
      timer:sleep(infinity)
    end
  ),
  ok = ecomet_subscription_query:subscribe(Subscribe1#subscribe{
    client = Client2
  }),

  State2 = sys:get_state(QueryServer),
  ?LOGDEBUG("State2 ~p",[State2]),

  #state{
    queries = Queries2,
    key2ref = KeyRef1,
    clients = Clients2
  } = State2,

  ?assertEqual(
    #{
      Ref1 => Query1#query{
        count = 2
      }
    },
    Queries2
  ),

  #{
    Client2 := #client{
      monitor_ref = Client2MRef
    }
  } = Clients2,

  ?assertEqual(
    #{
      Client1 => C1,
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref1
        }
      }
    },
    Clients2
  ),

  {monitors, Monitors2} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client1}, Monitors2)),
  ?assertEqual(true, lists:member({process,Client2}, Monitors2)),

  %---------------Third subscription----------------------------
  % The subscriptions are verified before they reach the query server,
  % it doesn't reply to the client and ignores the not unique subscription
  ok = ecomet_subscription_query:subscribe(Subscribe1#subscribe{
    client = Client2,
    conditions = {<<"f2">>,'=', value2}
  }),
  ?assertEqual(State2, sys:get_state(QueryServer)),

  Subscribe3 = Subscribe1#subscribe{
    id = id2,
    client = Client2,
    conditions = {<<"f2">>,'=', value2}
  },
  Key3 = ?key(Subscribe3),

  ok = ecomet_subscription_query:subscribe(Subscribe3),
  wait_queries(),

  State3 = sys:get_state(QueryServer),
  ?LOGDEBUG("State3 ~p",[State3]),


  #state{
    queries = Queries3,
    key2ref = KeyRef3,
    clients = Clients3
  } = State3,

  #{Key3 := Ref3} = KeyRef3,
  ?assertEqual(
    #{
      Key1 => Ref1,
      Key3 => Ref3
    },
    KeyRef3
  ),

  #{
    Ref3 := Query3 = #query{
      key = Key3,
      count = 1,
      index = _
    }
  }= Queries3,

  ?assertEqual(
    #{
      Ref1 => Query1#query{
        count = 2
      },
      Ref3 => Query3
    },
    Queries3
  ),

  ?assertEqual(
    #{
      Client1 => #client{
        monitor_ref = Client1MRef,
        subs = #{
          id1 => Ref1
        }
      },
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref1,
          id2 => Ref3
        }
      }
    },
    Clients3
  ),

  %------------------------unsubscribe-----------------------
  ecomet_subscription_query:unsubscribe( Client1, id1 ),

  State4 = sys:get_state(QueryServer),
  ?LOGDEBUG("State4 ~p",[State4]),

  #state{
    queries = Queries4,
    key2ref = KeyRef4,
    clients = Clients4
  } = State4,
  ?assertEqual(
    #{
      Ref1 => Query1#query{
        count = 1
      },
      Ref3 => Query3
    },
    Queries4
  ),
  ?assertEqual( KeyRef3, KeyRef4 ),

  ?assertEqual(
    #{
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref1,
          id2 => Ref3
        }
      }
    },
    Clients4
  ),

  {monitors, Monitors4} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client1}, Monitors4)),
  ?assertEqual(true, lists:member({process,Client2}, Monitors4)),

  % Unsubscribe not existing subscription, nothing changes
  ecomet_subscription_query:unsubscribe( Client1, id1 ),
  State4 = sys:get_state(QueryServer),
  exit(Client1, shutdown),

  %----------------Unsubscribe id2-----------------------
  ecomet_subscription_query:unsubscribe( Client2, id2 ),
  State5 = sys:get_state(QueryServer),

  #state{
    queries = Queries5,
    key2ref = KeyRef5,
    clients = Clients5
  } = State5,

  ?assertEqual(
    #{
      Ref1 => Query1#query{
        count = 1
      }
    },
    Queries5
  ),
  ?assertEqual(
    #{
      Key1 => Ref1
    },
    KeyRef5
  ),

  ?assertEqual(
    #{
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref1
        }
      }
    },
    Clients5
  ),

  {monitors, Monitors5} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client2}, Monitors5)),

  %----------------Kill client2--------------
  exit(Client2, shutdown),
  timer:sleep(100),
  State6 = sys:get_state(QueryServer),

  ?assertEqual(State0, State6),

  {monitors, Monitors6} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client2}, Monitors6)),

  ok.

index_test(_Config) ->
  catch meck:unload(ecomet_query),
  catch meck:unload(ecomet_schema),
  meck:new(ecomet_query, [passthrough]),
  meck:expect(ecomet_query, system, fun ?MODULE:query_get/3),
  meck:new(ecomet_schema, [passthrough]),
  meck:expect(ecomet_schema, get_db_tags, fun(_DB)->[] end),
  mock_schema_subscribe(),

  ok = ensure_subscription_sup_started(),

  QueryServer = whereis(ecomet_subscription_query),
  EmptyQueryState = #state{
    queries = #{},
    key2ref = #{},
    clients = #{}
  },
  ?assertEqual(EmptyQueryState, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  assert_find_refs(#{
    action => update,
    db => root,
    tags => {?EMPTY_SET, ?EMPTY_SET, ?EMPTY_SET}
  }, []),
  ?assertEqual(false, meck:called(ecomet_schema, get_db_tags, [root])),

  Client = spawn(fun()-> timer:sleep(infinity) end),
  Read = fun maps:with/2,

  SimpleSubscribe = #subscribe{
    id = simple_id,
    client = Client,
    dbs = [root],
    read = Read,
    deps = [<<"simple_f">>],
    conditions = {<<"simple_f">>,'=',<<"simple_v">>},
    params = #{
      stateless => true,
      no_feedback => false
    }
  },
  MediumSubscribe = #subscribe{
    id = medium_id,
    client = Client,
    dbs = [root],
    read = Read,
    deps = [<<"medium_a">>,<<"medium_b">>],
    conditions = {'AND',[
      {<<"medium_a">>,'=',<<"a">>},
      {<<"medium_b">>,'=',<<"b">>}
    ]},
    params = #{
      stateless => true,
      no_feedback => false
    }
  },
  ComplexSubscribe = #subscribe{
    id = complex_id,
    client = Client,
    dbs = [root],
    read = Read,
    deps = [<<"complex_x">>,<<"complex_y">>,<<"complex_not">>,<<"complex_direct">>],
    conditions = {'ANDNOT',
      {'AND',[
        {'OR',[
          {<<"complex_x">>,'=',<<"x">>},
          {<<"complex_y">>,'=',<<"y">>}
        ]},
        {<<"complex_direct">>,':>',10}
      ]},
      {<<"complex_not">>,'=',<<"deny">>}
    },
    params = #{
      stateless => true,
      no_feedback => false
    }
  },

  ok = ecomet_subscription_query:subscribe(SimpleSubscribe),
  ok = ecomet_subscription_query:subscribe(MediumSubscribe),
  ok = ecomet_subscription_query:subscribe(ComplexSubscribe),
  wait_queries(),

  SimpleKey = ?key(SimpleSubscribe),
  MediumKey = ?key(MediumSubscribe),
  ComplexKey = ?key(ComplexSubscribe),

  #state{
    queries = Queries1,
    key2ref = Key2Ref1,
    clients = Clients1
  } = sys:get_state(QueryServer),

  SimpleRef = maps:get(SimpleKey, Key2Ref1),
  MediumRef = maps:get(MediumKey, Key2Ref1),
  ComplexRef = maps:get(ComplexKey, Key2Ref1),

  #{
    Client := #client{
      monitor_ref = ClientMonitor,
      subs = ClientSubs
    }
  } = Clients1,

  ?assertEqual(
    #{
      simple_id => SimpleRef,
      medium_id => MediumRef,
      complex_id => ComplexRef
    },
    ClientSubs
  ),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client}, Monitors1)),

  SimpleIndex = expected_index(SimpleSubscribe#subscribe.conditions, SimpleSubscribe#subscribe.dbs),
  MediumIndex = expected_index(MediumSubscribe#subscribe.conditions, MediumSubscribe#subscribe.dbs),
  ComplexIndex = expected_index(ComplexSubscribe#subscribe.conditions, ComplexSubscribe#subscribe.dbs),

  assert_query_index(Queries1, SimpleRef, SimpleIndex),
  assert_query_index(Queries1, MediumRef, MediumIndex),
  assert_query_index(Queries1, ComplexRef, ComplexIndex),

  assert_indexes_present(SimpleIndex, SimpleRef),
  assert_indexes_present(MediumIndex, MediumRef),
  assert_indexes_present(ComplexIndex, ComplexRef),

  AllComplexTags = lists:append([
    gb_sets:to_list(?SET_OR(And, Not))
    || #index{'&' = And, '!' = Not} <- ComplexIndex
  ]),
  ?assertEqual(
    [],
    [Tag || {Field, _, _} = Tag <- AllComplexTags, Field =:= <<"complex_direct">>]
  ),

  assert_index_keys([SimpleIndex, MediumIndex, ComplexIndex]),

  SimpleMask = (hd(SimpleIndex))#index.'&',
  MediumMask = (hd(MediumIndex))#index.'&',
  ComplexEntry = hd(ComplexIndex),
  ComplexMask = ComplexEntry#index.'&',
  ComplexNot = ComplexEntry#index.'!',

  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => SimpleMask
    },
    [SimpleRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => MediumMask
    },
    [MediumRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => remove_one_tag(MediumMask)
    },
    []
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => ComplexMask
    },
    [ComplexRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => ?SET_OR(ComplexMask, ComplexNot)
    },
    []
  ),
  assert_find_refs(
    #{
      action => create,
      db => other_db,
      tags => SimpleMask
    },
    []
  ),

  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, MediumMask, ?EMPTY_SET}
    },
    [MediumRef]
  ),
  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, ?SET_OR(ComplexMask, ComplexNot), ?EMPTY_SET}
    },
    []
  ),
  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, ComplexMask, ComplexNot}
    },
    [ComplexRef]
  ),

  ecomet_subscription_query:unsubscribe(Client, complex_id),
  timer:sleep(100),

  #state{
    queries = Queries2,
    key2ref = Key2Ref2,
    clients = Clients2
  } = sys:get_state(QueryServer),
  ?assertEqual(false, maps:is_key(ComplexRef, Queries2)),
  ?assertEqual(false, maps:is_key(ComplexKey, Key2Ref2)),
  assert_indexes_absent(ComplexIndex),
  ?assertEqual(
    #{
      Client => #client{
        monitor_ref = ClientMonitor,
        subs = #{
          simple_id => SimpleRef,
          medium_id => MediumRef
        }
      }
    },
    Clients2
  ),

  assert_index_keys([SimpleIndex, MediumIndex]),

  ecomet_subscription_query:unsubscribe(Client, medium_id),
  timer:sleep(100),

  #state{
    queries = Queries3,
    key2ref = Key2Ref3,
    clients = Clients3
  } = sys:get_state(QueryServer),
  ?assertEqual(false, maps:is_key(MediumRef, Queries3)),
  ?assertEqual(false, maps:is_key(MediumKey, Key2Ref3)),
  assert_indexes_absent(MediumIndex),
  ?assertEqual(
    #{
      Client => #client{
        monitor_ref = ClientMonitor,
        subs = #{
          simple_id => SimpleRef
        }
      }
    },
    Clients3
  ),

  assert_index_keys([SimpleIndex]),

  SharedSubscribe = SimpleSubscribe#subscribe{
    id = shared_id,
    conditions = {'OR', [SimpleSubscribe#subscribe.conditions, {<<"x">>,'=',1}]}
  },
  ok = ecomet_subscription_query:subscribe(SharedSubscribe),
  wait_queries(),
  #state{key2ref = Key2Ref4} = sys:get_state(QueryServer),
  SharedRef = maps:get(?key(SharedSubscribe), Key2Ref4),
  assert_indexes_present(SimpleIndex, SharedRef),

  % Ordered index keys and mask tags compare integer and float values by magnitude.
  NumericTag = {<<"x">>,1.0,simple},
  CreateLog = #{action => create, db => root, tags => ?NEW_SET([NumericTag])},
  assert_find_refs(CreateLog, [SharedRef]),

  % Both branches match the shared query across gaps in the mask.
  ExtraTags = ?NEW_SET([{<<"a">>,0,simple}, {<<"t">>,0,simple}, NumericTag, {<<"z">>,0,simple}]),
  BothLog = CreateLog#{ tags => ?SET_OR(SimpleMask, ExtraTags) },
  assert_find_refs(BothLog, [SimpleRef, SharedRef]),

  ok = ecomet_subscription_query:unsubscribe(Client, shared_id),
  sys:get_state(QueryServer),
  assert_index_keys([SimpleIndex]),
  assert_find_refs(BothLog, [SimpleRef]),

  ecomet_subscription_query:unsubscribe(Client, simple_id),
  timer:sleep(100),

  ?assertEqual(EmptyQueryState, sys:get_state(QueryServer)),
  assert_indexes_absent(SimpleIndex),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  exit(Client, shutdown),

  catch meck:unload(ecomet_schema),
  catch meck:unload(ecomet_query),
  ok.

%--------------------------------------------------------------
% The initial set of a query is prepared in a separate process
%--------------------------------------------------------------
% The query waits for its initial set, the query server serves the other requests
init_query_test(_Config) ->

  QueryServer = start_query_server(),
  State0 = sys:get_state(QueryServer),

  Client1 = spawn(fun()-> timer:sleep(infinity) end),
  Client2 = spawn(fun()-> timer:sleep(infinity) end),

  Conditions1 = {<<"f1">>,'=', value1},
  Subscribe1 = #subscribe{
    id = id1,
    client = Client1,
    dbs = [db1],
    read = fun maps:with/2,
    deps = [<<"f1">>,<<"f2">>],
    conditions = Conditions1,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },
  Key1 = ?key(Subscribe1),
  Index1 = expected_index(Conditions1, [db1]),

  %---------------The query waits for the initial set----------------------------
  ok = ecomet_subscription_query:subscribe(Subscribe1),
  Init1 = init_process(Conditions1),

  State1 = sys:get_state(QueryServer),
  ?LOGDEBUG("State1 ~p",[State1]),

  #state{
    queries = Queries1,
    key2ref = KeyRef1,
    clients = Clients1
  } = State1,

  #{Key1 := Ref1} = KeyRef1,

  ?assertEqual(
    #{Key1 => Ref1},
    KeyRef1
  ),

  ?assertEqual(
    #{
      Ref1 => #init_query{
        key = Key1,
        index = Index1,
        conditions = Conditions1,
        subs = #{
          {Client1, id1} => Subscribe1
        },
        pid = Init1
      }
    },
    Queries1
  ),

  #{
    Client1 := C1 = #client{
      monitor_ref = Client1MRef
    }
  } = Clients1,
  ?assertEqual(
    #{
      Client1 => #client{
        monitor_ref = Client1MRef,
        subs = #{
          id1 => Ref1
        }
      }
    },
    Clients1
  ),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client1}, Monitors1)),

  {links, Links1} = erlang:process_info(QueryServer, links),
  ?assertEqual(true, lists:member(Init1, Links1)),

  % The index is built before the initial set is requested. The workers find the query
  % and keep the objects committed in the meantime
  assert_indexes_present(Index1, Ref1),
  assert_find_refs(
    #{
      action => create,
      db => db1,
      tags => (hd(Index1))#index.'&'
    },
    [Ref1]
  ),

  % The workers get the query only with its initial set
  ?assertEqual([], worker_requests()),

  %---------------The second client joins the waiting query----------------------------
  Subscribe2 = Subscribe1#subscribe{
    client = Client2
  },
  ok = ecomet_subscription_query:subscribe(Subscribe2),

  State2 = sys:get_state(QueryServer),
  ?LOGDEBUG("State2 ~p",[State2]),

  #state{
    queries = Queries2,
    key2ref = KeyRef1,
    clients = Clients2
  } = State2,

  ?assertEqual(
    #{
      Ref1 => #init_query{
        key = Key1,
        index = Index1,
        conditions = Conditions1,
        subs = #{
          {Client1, id1} => Subscribe1,
          {Client2, id1} => Subscribe2
        },
        pid = Init1
      }
    },
    Queries2
  ),

  #{
    Client2 := #client{
      monitor_ref = Client2MRef
    }
  } = Clients2,

  ?assertEqual(
    #{
      Client1 => C1,
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref1
        }
      }
    },
    Clients2
  ),

  ?assertEqual([], worker_requests()),

  %---------------The other query doesn't wait for the first one----------------------------
  Conditions3 = {<<"f2">>,'=', value2},
  Subscribe3 = Subscribe1#subscribe{
    id = id2,
    conditions = Conditions3
  },
  Key3 = ?key(Subscribe3),

  ok = ecomet_subscription_query:subscribe(Subscribe3),
  Init3 = init_process(Conditions3),
  InitSet3 = release(Init3),

  State3 = sys:get_state(QueryServer),
  ?LOGDEBUG("State3 ~p",[State3]),

  #state{
    queries = Queries3,
    key2ref = KeyRef3,
    clients = Clients3
  } = State3,

  #{Key3 := Ref3} = KeyRef3,
  ?assertEqual(
    #{
      Key1 => Ref1,
      Key3 => Ref3
    },
    KeyRef3
  ),

  Query3 = #query{
    key = Key3,
    count = 1,
    index = expected_index(Conditions3, [db1])
  },
  ?assertEqual(
    Queries2#{
      Ref3 => Query3
    },
    Queries3
  ),

  ?assertEqual(
    [
      {init_query, [Ref3, Subscribe3, InitSet3]}
    ],
    worker_requests()
  ),

  %---------------The query gets the initial set----------------------------
  InitSet1 = release(Init1),

  State4 = sys:get_state(QueryServer),
  ?LOGDEBUG("State4 ~p",[State4]),

  ?assertEqual(
    #state{
      queries = #{
        Ref1 => #query{
          key = Key1,
          count = 2,
          index = Index1
        },
        Ref3 => Query3
      },
      key2ref = KeyRef3,
      clients = Clients3
    },
    State4
  ),

  % All the waiting subscriptions reach the workers
  [
    {init_query, [Ref1, InitSubscribe, InitSet1]},
    {add_query_client, [Ref1, AddSubscribe]}
  ] = worker_requests(),
  ?assertEqual(
    lists:sort([Subscribe1, Subscribe2]),
    lists:sort([InitSubscribe, AddSubscribe])
  ),

  assert_indexes_present(Index1, Ref1),

  %---------------The started queries are removed as usual----------------------------
  ecomet_subscription_query:unsubscribe( Client1, id1 ),
  ecomet_subscription_query:unsubscribe( Client2, id1 ),
  ecomet_subscription_query:unsubscribe( Client1, id2 ),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  ?assertEqual(
    [
      {remove_query_client, [Ref1, Client1, id1]},
      {remove_query_client, [Ref1, Client2, id1]},
      {remove_query_client, [Ref3, Client1, id2]}
    ],
    worker_requests()
  ),

  exit(Client1, shutdown),
  exit(Client2, shutdown),

  ok.

% A client leaves the query that still waits for its initial set, the others stay
init_query_unsubscribe_test(_Config) ->

  QueryServer = start_query_server(),
  State0 = sys:get_state(QueryServer),

  Client1 = spawn(fun()-> timer:sleep(infinity) end),
  Client2 = spawn(fun()-> timer:sleep(infinity) end),

  Conditions = {<<"f1">>,'=', value1},
  Subscribe1 = #subscribe{
    id = id1,
    client = Client1,
    dbs = [db1],
    read = fun maps:with/2,
    deps = [<<"f1">>,<<"f2">>],
    conditions = Conditions,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },
  Subscribe2 = Subscribe1#subscribe{
    client = Client2
  },
  Key = ?key(Subscribe1),
  Index = expected_index(Conditions, [db1]),

  ok = ecomet_subscription_query:subscribe(Subscribe1),
  Init = init_process(Conditions),
  ok = ecomet_subscription_query:subscribe(Subscribe2),

  %---------------The first client leaves----------------------------
  ecomet_subscription_query:unsubscribe( Client1, id1 ),

  State1 = sys:get_state(QueryServer),
  ?LOGDEBUG("State1 ~p",[State1]),

  #state{
    queries = Queries1,
    key2ref = KeyRef1,
    clients = Clients1
  } = State1,

  #{Key := Ref} = KeyRef1,

  ?assertEqual(
    #{
      Ref => #init_query{
        key = Key,
        index = Index,
        conditions = Conditions,
        subs = #{
          {Client2, id1} => Subscribe2
        },
        pid = Init
      }
    },
    Queries1
  ),

  #{
    Client2 := #client{
      monitor_ref = Client2MRef
    }
  } = Clients1,
  ?assertEqual(
    #{
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref
        }
      }
    },
    Clients1
  ),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client1}, Monitors1)),
  ?assertEqual(true, lists:member({process,Client2}, Monitors1)),

  % The query still waits for the initial set
  ?assertEqual(true, is_process_alive(Init)),
  assert_indexes_present(Index, Ref),

  % The workers don't know the subscription, there is nothing to remove from them
  ?assertEqual([], worker_requests()),

  %---------------The query is started for the second client only----------------------------
  InitSet = release(Init),

  State2 = sys:get_state(QueryServer),
  ?LOGDEBUG("State2 ~p",[State2]),

  ?assertEqual(
    State1#state{
      queries = #{
        Ref => #query{
          key = Key,
          count = 1,
          index = Index
        }
      }
    },
    State2
  ),

  ?assertEqual(
    [
      {init_query, [Ref, Subscribe2, InitSet]}
    ],
    worker_requests()
  ),

  %---------------The second client leaves the started query----------------------------
  ecomet_subscription_query:unsubscribe( Client2, id1 ),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  ?assertEqual(
    [
      {remove_query_client, [Ref, Client2, id1]}
    ],
    worker_requests()
  ),

  exit(Client1, shutdown),
  exit(Client2, shutdown),

  ok.

% The last client leaves the query that still waits for its initial set
init_query_cancel_test(_Config) ->

  QueryServer = start_query_server(),
  State0 = sys:get_state(QueryServer),

  Client = spawn(fun()-> timer:sleep(infinity) end),

  Conditions = {<<"f1">>,'=', value1},
  Subscribe = #subscribe{
    id = id1,
    client = Client,
    dbs = [db1],
    read = fun maps:with/2,
    deps = [<<"f1">>,<<"f2">>],
    conditions = Conditions,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },
  Key = ?key(Subscribe),
  Index = expected_index(Conditions, [db1]),
  Log = #{
    action => create,
    db => db1,
    tags => (hd(Index))#index.'&'
  },

  ok = ecomet_subscription_query:subscribe(Subscribe),
  Init = init_process(Conditions),
  [Ref] = ecomet_subscription_query:find(Log),

  %---------------The query is cancelled----------------------------
  InitMRef = erlang:monitor(process, Init),
  ecomet_subscription_query:unsubscribe( Client, id1 ),

  ?assertEqual(State0, sys:get_state(QueryServer)),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client}, Monitors1)),

  % The workers can't find the query anymore
  ?assertEqual([], ets:tab2list(?S_INDEX)),
  assert_find_refs(Log, []),

  % The initial set is not needed, the query server stays alive without the init process
  receive
    {'DOWN', InitMRef, process, Init, InitReason}->
      ?assertEqual(killed, InitReason)
  after
    1000->
      error(init_process_is_not_killed)
  end,
  ?assertEqual(QueryServer, whereis(ecomet_subscription_query)),

  % The workers drop the objects they keep for the query
  ?assertEqual(
    [
      {cancel_query, [Ref]}
    ],
    worker_requests()
  ),

  %---------------The late initial set is ignored----------------------------
  % The init process could send the set just before it was killed
  gen_server:cast(QueryServer, {init_query, Ref, #{}}),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], worker_requests()),

  %---------------The same query is subscribed again----------------------------
  ok = ecomet_subscription_query:subscribe(Subscribe),
  Init2 = init_process(Conditions),
  [Ref2] = ecomet_subscription_query:find(Log),
  ?assertNotEqual(Ref, Ref2),

  InitSet2 = release(Init2),

  #state{
    queries = Queries2,
    key2ref = KeyRef2
  } = sys:get_state(QueryServer),

  ?assertEqual(
    #{Key => Ref2},
    KeyRef2
  ),
  ?assertEqual(
    #{
      Ref2 => #query{
        key = Key,
        count = 1,
        index = Index
      }
    },
    Queries2
  ),

  ?assertEqual(
    [
      {init_query, [Ref2, Subscribe, InitSet2]}
    ],
    worker_requests()
  ),

  ecomet_subscription_query:unsubscribe( Client, id1 ),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  ?assertEqual(
    [
      {remove_query_client, [Ref2, Client, id1]}
    ],
    worker_requests()
  ),

  exit(Client, shutdown),

  ok.

% A client dies when its queries still wait for the initial sets
init_query_client_down_test(_Config) ->

  QueryServer = start_query_server(),
  State0 = sys:get_state(QueryServer),

  Client1 = spawn(fun()-> timer:sleep(infinity) end),
  Client2 = spawn(fun()-> timer:sleep(infinity) end),

  % Only Client1 is subscribed to the first query
  Conditions1 = {<<"f1">>,'=', value1},
  Subscribe1 = #subscribe{
    id = id1,
    client = Client1,
    dbs = [db1],
    read = fun maps:with/2,
    deps = [<<"f1">>,<<"f2">>],
    conditions = Conditions1,
    params = #{
      stateless => false,
      no_feedback => false
    }
  },
  Key1 = ?key(Subscribe1),

  % Both clients are subscribed to the second query
  Conditions2 = {<<"f2">>,'=', value2},
  Subscribe2 = Subscribe1#subscribe{
    id = id2,
    conditions = Conditions2
  },
  Subscribe3 = Subscribe2#subscribe{
    id = id1,
    client = Client2
  },
  Key2 = ?key(Subscribe2),
  Index2 = expected_index(Conditions2, [db1]),

  ok = ecomet_subscription_query:subscribe(Subscribe1),
  Init1 = init_process(Conditions1),
  ok = ecomet_subscription_query:subscribe(Subscribe2),
  Init2 = init_process(Conditions2),
  ok = ecomet_subscription_query:subscribe(Subscribe3),

  #state{
    key2ref = #{
      Key1 := Ref1,
      Key2 := Ref2
    }
  } = sys:get_state(QueryServer),

  %---------------Kill client1----------------------------
  Init1MRef = erlang:monitor(process, Init1),
  exit(Client1, shutdown),

  % The first query has no clients, it is cancelled
  receive
    {'DOWN', Init1MRef, process, Init1, Init1Reason}->
      ?assertEqual(killed, Init1Reason)
  after
    1000->
      error(init_process_is_not_killed)
  end,

  State1 = sys:get_state(QueryServer),
  ?LOGDEBUG("State1 ~p",[State1]),

  #state{
    queries = Queries1,
    key2ref = KeyRef1,
    clients = Clients1
  } = State1,

  ?assertEqual(
    #{Key2 => Ref2},
    KeyRef1
  ),

  % The second query still waits for the initial set with Client2
  ?assertEqual(
    #{
      Ref2 => #init_query{
        key = Key2,
        index = Index2,
        conditions = Conditions2,
        subs = #{
          {Client2, id1} => Subscribe3
        },
        pid = Init2
      }
    },
    Queries1
  ),
  ?assertEqual(true, is_process_alive(Init2)),

  #{
    Client2 := #client{
      monitor_ref = Client2MRef
    }
  } = Clients1,
  ?assertEqual(
    #{
      Client2 => #client{
        monitor_ref = Client2MRef,
        subs = #{
          id1 => Ref2
        }
      }
    },
    Clients1
  ),

  {monitors, Monitors1} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client1}, Monitors1)),
  ?assertEqual(true, lists:member({process,Client2}, Monitors1)),

  assert_index_keys([Index2]),

  ?assertEqual(
    [
      {cancel_query, [Ref1]}
    ],
    worker_requests()
  ),

  %---------------The second query is started for Client2----------------------------
  InitSet2 = release(Init2),

  ?assertEqual(
    State1#state{
      queries = #{
        Ref2 => #query{
          key = Key2,
          count = 1,
          index = Index2
        }
      }
    },
    sys:get_state(QueryServer)
  ),

  ?assertEqual(
    [
      {init_query, [Ref2, Subscribe3, InitSet2]}
    ],
    worker_requests()
  ),

  %---------------Kill client2----------------------------
  exit(Client2, shutdown),
  ok = meck:wait(ecomet_subscription_object, remove_query_client, [Ref2, Client2, id1], 1000),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  ?assertEqual(
    [
      {remove_query_client, [Ref2, Client2, id1]}
    ],
    worker_requests()
  ),

  %---------------The client is dead before its subscription reaches the query server------------
  ok = ecomet_subscription_query:subscribe(Subscribe1),
  ok = meck:wait(ecomet_subscription_object, cancel_query, '_', 1000),

  ?assertEqual(State0, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),

  [
    {cancel_query, [Ref3]}
  ] = worker_requests(),
  ?assertNotEqual(Ref1, Ref3),

  {monitors, Monitors3} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client1}, Monitors3)),

  ok.

%--------------------------------------------------------------
% Mocking
%--------------------------------------------------------------
query_get(_DBs,_Fields, _Conditions)->
  ecomet_resultset:new().

% The initial set of a query is not ready until the test case releases it
mock_query_wait()->
  Self = self(),
  meck:new(ecomet_query, [passthrough]),
  meck:expect(ecomet_query, system, fun(_DBs, rs, Conditions)->
    Self ! {init_query, self(), Conditions},
    receive
      release -> ecomet_resultset:new()
    end
  end).

% The test case controls the initial sets and sees the requests to the workers
start_query_server()->
  mock_query_wait(),
  meck:new(ecomet_schema, [passthrough]),
  meck:expect(ecomet_schema, get_db_tags, fun(_DB)->[] end),
  meck:new(ecomet_subscription_object, [passthrough]),
  mock_schema_subscribe(),

  {ok, _} = ecomet_subscription_sup:start_link(),
  whereis(ecomet_subscription_query).

% The process that prepares the initial set of the query
init_process(Conditions)->
  receive
    {init_query, PID, Conditions}->
      PID
  after
    1000->
      error({init_process_is_not_started, Conditions})
  end.

% Let the query get its initial set. The process that prepares the set groups it by the workers
release(Init)->
  MRef = erlang:monitor(process, Init),
  Init ! release,
  receive
    {'DOWN', MRef, process, Init, _}->
      ok
  end,
  [{Init, {ecomet_subscription_object, group_by_workers, [_Set]}, InitSet}] =
    meck:history(ecomet_subscription_object, Init),
  InitSet.

% The requests that the query server has sent to the workers since the previous check
worker_requests()->
  QueryServer = whereis(ecomet_subscription_query),
  Requests = [
    {Request, Args}
    || {_PID, {_Module, Request, Args}, _Result} <- meck:history(ecomet_subscription_object, QueryServer)
  ],
  meck:reset(ecomet_subscription_object),
  Requests.

% The initial set of a query is prepared in a separate process,
% the query is started when the query server gets the set
wait_queries()->
  #state{
    queries = Queries
  } = sys:get_state(ecomet_subscription_query),
  case [PID || #init_query{pid = PID} <- maps:values(Queries)] of
    []->
      ok;
    InitProcesses->
      [ begin
          MRef = erlang:monitor(process, PID),
          receive
            {'DOWN', MRef, process, PID, _}->
              ok
          end
        end || PID <- InitProcesses ],
      wait_queries()
  end.

mock_schema_subscribe()->
  catch meck:unload(zaya),
  meck:new(zaya, [passthrough]),
  meck:expect(zaya, schema_subscribe, fun(_Pid)-> ok end).

ensure_subscription_sup_started()->
  case whereis(ecomet_subscription_sup) of
    undefined ->
      {ok, _} = ecomet_subscription_sup:start_link(),
      ok;
    _->
      ok
  end.

expected_index(Conditions, DBs)->
  IndexDBs =
    if
      is_list(DBs)-> ordsets:from_list(DBs);
      true -> DBs
    end,
  compile_expected_index(
    ecomet_resultset:subscription_prepare(Conditions),
    IndexDBs
  ).

compile_expected_index([{[Tag|_] = And, Not}|Rest], DBs)->
  [#index{
    tag = Tag,
    '&' = ?NEW_SET(And),
    '!' = ?NEW_SET(Not),
    db = DBs
  } | compile_expected_index(Rest, DBs)];
compile_expected_index([], _DBs)->
  [].

assert_query_index(Queries, Ref, ExpectedIndex)->
  #query{
    count = 1,
    index = ActualIndex
  } = maps:get(Ref, Queries),
  ?assertEqual(lists:sort(ExpectedIndex), lists:sort(ActualIndex)).

assert_indexes_present(Indexes, Ref)->
  lists:foreach(
    fun(#index{tag = Tag} = Index)->
      [{_, TagIndexes}] = ets:lookup(?S_INDEX, {tag, Tag, 1}),
      ?assertEqual(true, maps:is_key(Index, TagIndexes)),
      Subscribers = maps:get(Index, TagIndexes),
      ?assertEqual(true, maps:is_key(Ref, Subscribers))
    end,
    Indexes
  ).

assert_indexes_absent(Indexes)->
  lists:foreach(
    fun(#index{tag = Tag})->
      ?assertEqual([], ets:lookup(?S_INDEX, {tag, Tag, 1}))
    end,
    Indexes
  ).

assert_index_keys(IndexGroups)->
  Keys = [{tag, Tag, 1} || #index{tag = Tag} <- lists:append(IndexGroups)],
  ?assertEqual(lists:usort(Keys), lists:sort([Key || {Key, _} <- ets:tab2list(?S_INDEX)])).

assert_find_refs(Log, ExpectedRefs)->
  ?assertEqual(lists:sort(ExpectedRefs), lists:sort(ecomet_subscription_query:find(Log))).

remove_one_tag(Set)->
  [_Tag|Rest] = gb_sets:to_list(Set),
  ?NEW_SET(Rest).
