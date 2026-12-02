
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

-define(NAME(N),list_to_atom("ecomet_subscription_object_"++integer_to_list(N))).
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
  transform_test/1,
  index_test/1,
  destroy_client_test/1,
  batch_test/1,
  query_get/3
]).


all()->
  [
    transform_test,
    index_test,
    destroy_client_test,
    batch_test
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
  catch meck:unload(zaya),
  ok.

%--------------------------------------------------------------
% Set bit
%--------------------------------------------------------------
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
  % The duplicate subscription is confirmed but only logged, the state is not changed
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

  Global1 = indexes_global([SimpleIndex, MediumIndex, ComplexIndex]),
  assert_workers_global(Global1),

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
    Global1,
    [SimpleRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => MediumMask
    },
    Global1,
    [MediumRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => remove_one_tag(MediumMask)
    },
    Global1,
    []
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => ComplexMask
    },
    Global1,
    [ComplexRef]
  ),
  assert_find_refs(
    #{
      action => create,
      db => root,
      tags => ?SET_OR(ComplexMask, ComplexNot)
    },
    Global1,
    []
  ),
  assert_find_refs(
    #{
      action => create,
      db => other_db,
      tags => SimpleMask
    },
    Global1,
    []
  ),

  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, MediumMask, ?EMPTY_SET}
    },
    Global1,
    [MediumRef]
  ),
  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, ?SET_OR(ComplexMask, ComplexNot), ?EMPTY_SET}
    },
    Global1,
    []
  ),
  assert_find_refs(
    #{
      action => update,
      db => root,
      tags => {?EMPTY_SET, ComplexMask, ComplexNot}
    },
    Global1,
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

  Global2 = indexes_global([SimpleIndex, MediumIndex]),
  assert_workers_global(Global2),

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

  Global3 = indexes_global([SimpleIndex]),
  assert_workers_global(Global3),

  ecomet_subscription_query:unsubscribe(Client, simple_id),
  timer:sleep(100),

  ?assertEqual(EmptyQueryState, sys:get_state(QueryServer)),
  assert_indexes_absent(SimpleIndex),
  ?assertEqual([], ets:tab2list(?S_INDEX)),
  assert_workers_global(?EMPTY_SET),

  exit(Client, shutdown),

  catch meck:unload(ecomet_schema),
  catch meck:unload(ecomet_query),
  ok.

destroy_client_test(_Config) ->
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

  Client1 = spawn(fun()-> timer:sleep(infinity) end),
  Client2 = spawn(fun()-> timer:sleep(infinity) end),
  Read = fun maps:with/2,

  % Client1 has two subscriptions to the shared query, Client2 has one
  SharedSubscribe = #subscribe{
    id = shared_a,
    client = Client1,
    dbs = [root],
    read = Read,
    deps = [<<"shared_f">>],
    conditions = {<<"shared_f">>,'=',<<"shared_v">>},
    params = #{
      stateless => true,
      no_feedback => false
    }
  },
  % Client1 is the only subscriber of the own query
  OwnSubscribe = #subscribe{
    id = own_id,
    client = Client1,
    dbs = [root],
    read = Read,
    deps = [<<"own_f">>],
    conditions = {<<"own_f">>,'=',<<"own_v">>},
    params = #{
      stateless => true,
      no_feedback => false
    }
  },

  ok = ecomet_subscription_query:subscribe(SharedSubscribe),
  ok = ecomet_subscription_query:subscribe(SharedSubscribe#subscribe{ id = shared_b }),
  ok = ecomet_subscription_query:subscribe(OwnSubscribe),
  ok = ecomet_subscription_query:subscribe(SharedSubscribe#subscribe{ id = shared_c, client = Client2 }),
  timer:sleep(100),

  SharedKey = ?key(SharedSubscribe),
  OwnKey = ?key(OwnSubscribe),

  #state{
    queries = Queries1,
    key2ref = Key2Ref1,
    clients = Clients1
  } = sys:get_state(QueryServer),

  SharedRef = maps:get(SharedKey, Key2Ref1),
  OwnRef = maps:get(OwnKey, Key2Ref1),

  #{
    SharedRef := SharedQuery = #query{ count = 3 },
    OwnRef := #query{ count = 1 }
  } = Queries1,

  #{
    Client1 := #client{
      subs = Client1Subs
    },
    Client2 := Client2State = #client{
      subs = Client2Subs
    }
  } = Clients1,
  ?assertEqual(
    #{
      shared_a => SharedRef,
      shared_b => SharedRef,
      own_id => OwnRef
    },
    Client1Subs
  ),
  ?assertEqual(
    #{
      shared_c => SharedRef
    },
    Client2Subs
  ),

  SharedIndex = expected_index(SharedSubscribe#subscribe.conditions, SharedSubscribe#subscribe.dbs),
  OwnIndex = expected_index(OwnSubscribe#subscribe.conditions, OwnSubscribe#subscribe.dbs),
  assert_indexes_present(SharedIndex, SharedRef),
  assert_indexes_present(OwnIndex, OwnRef),
  assert_workers_global(indexes_global([SharedIndex, OwnIndex])),
  assert_workers_queries(#{
    SharedRef => #{
      Client1 => [shared_a, shared_b],
      Client2 => [shared_c]
    },
    OwnRef => #{
      Client1 => [own_id]
    }
  }),

  %----------------Kill client1--------------
  exit(Client1, shutdown),
  timer:sleep(100),

  #state{
    queries = Queries2,
    key2ref = Key2Ref2,
    clients = Clients2
  } = sys:get_state(QueryServer),

  ?assertEqual(
    #{
      SharedRef => SharedQuery#query{ count = 1 }
    },
    Queries2
  ),
  ?assertEqual(
    #{
      SharedKey => SharedRef
    },
    Key2Ref2
  ),
  ?assertEqual(
    #{
      Client2 => Client2State
    },
    Clients2
  ),

  {monitors, Monitors2} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(false, lists:member({process,Client1}, Monitors2)),
  ?assertEqual(true, lists:member({process,Client2}, Monitors2)),

  assert_indexes_present(SharedIndex, SharedRef),
  assert_indexes_absent(OwnIndex),
  assert_workers_global(indexes_global([SharedIndex])),
  assert_workers_queries(#{
    SharedRef => #{
      Client2 => [shared_c]
    }
  }),

  %----------------Kill client2--------------
  exit(Client2, shutdown),
  timer:sleep(100),

  ?assertEqual(EmptyQueryState, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),
  assert_workers_global(?EMPTY_SET),
  assert_workers_queries(#{}),

  catch meck:unload(ecomet_schema),
  catch meck:unload(ecomet_query),
  ok.

batch_test(_Config) ->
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

  Client1 = spawn(fun()-> timer:sleep(infinity) end),
  Client2 = spawn(fun()-> timer:sleep(infinity) end),
  Client3 = spawn(fun()-> timer:sleep(infinity) end),

  % The queries A and B exist before the batch
  SubscribeA1 = batch_subscribe(a1, Client1, <<"batch_a">>),
  SubscribeB2 = batch_subscribe(b2, Client2, <<"batch_b">>),
  ok = ecomet_subscription_query:subscribe(SubscribeA1),
  ok = ecomet_subscription_query:subscribe(SubscribeB2),
  timer:sleep(100),

  #state{
    key2ref = Key2Ref1
  } = sys:get_state(QueryServer),
  ARef = maps:get(?key(SubscribeA1), Key2Ref1),
  BRef = maps:get(?key(SubscribeB2), Key2Ref1),
  Version1 = ecomet_subscription_query:global_snapshot_version(),

  %----------------The batch--------------------------------------
  % The server is suspended, the pending requests pile up in the mailbox
  % and are handled as one batch on resume
  SubscribeC1 = batch_subscribe(c1, Client1, <<"batch_c">>),
  SubscribeC2 = batch_subscribe(c2, Client2, <<"batch_c">>),
  SubscribeA3 = batch_subscribe(a3, Client3, <<"batch_a">>),
  SubscribeD1 = batch_subscribe(d1, Client1, <<"batch_d">>),
  SubscribeBad1 = (batch_subscribe(bad1, Client1, <<"bad_f">>))#subscribe{
    conditions = {<<"bad_f">>,'=',<<"bad_v">>}
  },
  SubscribeBad3 = SubscribeBad1#subscribe{
    id = bad3,
    client = Client3
  },
  SubscribeE1 = batch_subscribe(bad1, Client1, <<"batch_e">>),

  sys:suspend(QueryServer),

  % new query C, the second subscription joins it within the batch
  CallerC1 = pending_subscribe(QueryServer, SubscribeC1),
  CallerC2 = pending_subscribe(QueryServer, SubscribeC2),
  % new client of the existing query A
  CallerA3 = pending_subscribe(QueryServer, SubscribeA3),
  % the query B is left without subscriptions
  pending_unsubscribe(QueryServer, Client2, b2),
  % duplicate subscription
  CallerA1Dup = pending_subscribe(QueryServer, SubscribeA1),
  % the query D is created and destroyed within the batch
  CallerD1 = pending_subscribe(QueryServer, SubscribeD1),
  pending_unsubscribe(QueryServer, Client1, d1),
  % the query fails to initialize and is rolled back,
  % meanwhile client1 reuses the subscription id for the new query E
  CallerBad1 = pending_subscribe(QueryServer, SubscribeBad1),
  CallerBad3 = pending_subscribe(QueryServer, SubscribeBad3),
  pending_unsubscribe(QueryServer, Client1, bad1),
  CallerE1 = pending_subscribe(QueryServer, SubscribeE1),
  % re-subscribe with the same id within the batch
  pending_unsubscribe(QueryServer, Client3, a3),
  CallerA3Again = pending_subscribe(QueryServer, SubscribeA3),
  % client2 is down within the batch
  pending_down(QueryServer, Client2),

  sys:resume(QueryServer),

  % Every request is confirmed, the failed ones are only logged
  ?assertEqual(ok, subscribe_result(CallerC1)),
  ?assertEqual(ok, subscribe_result(CallerC2)),
  ?assertEqual(ok, subscribe_result(CallerA3)),
  ?assertEqual(ok, subscribe_result(CallerA1Dup)),
  ?assertEqual(ok, subscribe_result(CallerD1)),
  ?assertEqual(ok, subscribe_result(CallerBad1)),
  ?assertEqual(ok, subscribe_result(CallerBad3)),
  ?assertEqual(ok, subscribe_result(CallerE1)),
  ?assertEqual(ok, subscribe_result(CallerA3Again)),
  timer:sleep(100),

  #state{
    queries = Queries2,
    key2ref = Key2Ref2,
    clients = Clients2
  } = sys:get_state(QueryServer),

  CRef = maps:get(?key(SubscribeC1), Key2Ref2),
  ERef = maps:get(?key(SubscribeE1), Key2Ref2),
  ?assertEqual(
    #{
      ?key(SubscribeA1) => ARef,
      ?key(SubscribeC1) => CRef,
      ?key(SubscribeE1) => ERef
    },
    Key2Ref2
  ),
  #{
    ARef := #query{ count = 2 },
    CRef := #query{ count = 1 },
    ERef := #query{ count = 1 }
  } = Queries2,
  ?assertEqual(3, map_size(Queries2)),

  #{
    Client1 := #client{
      subs = Client1Subs
    },
    Client3 := #client{
      subs = Client3Subs
    }
  } = Clients2,
  ?assertEqual(2, map_size(Clients2)),
  ?assertEqual(
    #{
      a1 => ARef,
      c1 => CRef,
      bad1 => ERef
    },
    Client1Subs
  ),
  ?assertEqual(
    #{
      a3 => ARef
    },
    Client3Subs
  ),

  {monitors, Monitors2} = erlang:process_info(QueryServer, monitors),
  ?assertEqual(true, lists:member({process,Client1}, Monitors2)),
  ?assertEqual(false, lists:member({process,Client2}, Monitors2)),
  ?assertEqual(true, lists:member({process,Client3}, Monitors2)),

  AIndex = expected_index(SubscribeA1#subscribe.conditions, SubscribeA1#subscribe.dbs),
  BIndex = expected_index(SubscribeB2#subscribe.conditions, SubscribeB2#subscribe.dbs),
  CIndex = expected_index(SubscribeC1#subscribe.conditions, SubscribeC1#subscribe.dbs),
  DIndex = expected_index(SubscribeD1#subscribe.conditions, SubscribeD1#subscribe.dbs),
  EIndex = expected_index(SubscribeE1#subscribe.conditions, SubscribeE1#subscribe.dbs),
  BadIndex = expected_index(SubscribeBad1#subscribe.conditions, SubscribeBad1#subscribe.dbs),
  assert_indexes_present(AIndex, ARef),
  assert_indexes_present(CIndex, CRef),
  assert_indexes_present(EIndex, ERef),
  assert_indexes_removed(BIndex, BRef),
  assert_indexes_removed(DIndex, undefined),
  assert_indexes_absent(BadIndex),

  % One global update for the batch and one for the rollback of the failed query
  ?assertEqual(Version1 + 2, ecomet_subscription_query:global_snapshot_version()),
  assert_workers_global(indexes_global([AIndex, CIndex, EIndex])),
  assert_workers_queries(#{
    ARef => #{
      Client1 => [a1],
      Client3 => [a3]
    },
    CRef => #{
      Client1 => [c1]
    },
    ERef => #{
      Client1 => [bad1]
    }
  }),

  %----------------Group subscribe--------------------------------
  ManySubscribes = [
    (batch_subscribe({many, I}, Client1, <<"batch_many">>))#subscribe{
      conditions = {<<"many_",(integer_to_binary(I))/binary>>,'=',<<"v">>}
    }
    || I <- lists:seq(1, 50)
  ],
  ManyIndexes = [
    expected_index(S#subscribe.conditions, S#subscribe.dbs)
    || S <- ManySubscribes
  ],

  sys:suspend(QueryServer),
  ManyCallers = [pending_subscribe(QueryServer, S) || S <- ManySubscribes],
  sys:resume(QueryServer),

  [?assertEqual(ok, subscribe_result(Caller)) || Caller <- ManyCallers],
  timer:sleep(100),

  #state{
    queries = Queries3,
    key2ref = Key2Ref3
  } = sys:get_state(QueryServer),
  ?assertEqual(53, map_size(Queries3)),
  lists:foreach(
    fun({S, Index})->
      Ref = maps:get(?key(S), Key2Ref3),
      #{ Ref := #query{ count = 1 } } = Queries3,
      assert_indexes_present(Index, Ref)
    end,
    lists:zip(ManySubscribes, ManyIndexes)
  ),

  % One global update for the whole batch
  ?assertEqual(Version1 + 3, ecomet_subscription_query:global_snapshot_version()),
  assert_workers_global(indexes_global([AIndex, CIndex, EIndex | ManyIndexes])),

  %----------------Group unsubscribe------------------------------
  sys:suspend(QueryServer),
  [pending_unsubscribe(QueryServer, Client1, ID) || #subscribe{ id = ID } <- ManySubscribes],
  sys:resume(QueryServer),
  timer:sleep(100),

  #state{
    queries = Queries4,
    clients = Clients4
  } = sys:get_state(QueryServer),
  ?assertEqual(Queries2, Queries4),
  ?assertEqual(Clients2, Clients4),
  [assert_indexes_absent(Index) || Index <- ManyIndexes],

  ?assertEqual(Version1 + 4, ecomet_subscription_query:global_snapshot_version()),
  assert_workers_global(indexes_global([AIndex, CIndex, EIndex])),
  assert_workers_queries(#{
    ARef => #{
      Client1 => [a1],
      Client3 => [a3]
    },
    CRef => #{
      Client1 => [c1]
    },
    ERef => #{
      Client1 => [bad1]
    }
  }),

  %----------------Clean up---------------------------------------
  exit(Client1, shutdown),
  exit(Client3, shutdown),
  timer:sleep(100),

  ?assertEqual(EmptyQueryState, sys:get_state(QueryServer)),
  ?assertEqual([], ets:tab2list(?S_INDEX)),
  assert_workers_global(?EMPTY_SET),
  assert_workers_queries(#{}),

  catch meck:unload(ecomet_schema),
  catch meck:unload(ecomet_query),
  ok.

%--------------------------------------------------------------
% Mocking
%--------------------------------------------------------------
query_get(_DBs,_Fields, {<<"bad_f">>,'=',_Value})->
  throw(bad_query);
query_get(_DBs,_Fields, _Conditions)->
  ecomet_resultset:new().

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
      [{_, TagIndexes}] = ets:lookup(?S_INDEX, {tag, Tag}),
      ?assertEqual(true, maps:is_key(Index, TagIndexes)),
      Subscribers = maps:get(Index, TagIndexes),
      ?assertEqual(true, ordsets:is_element(Ref, Subscribers))
    end,
    Indexes
  ).

assert_indexes_absent(Indexes)->
  lists:foreach(
    fun(#index{tag = Tag})->
      ?assertEqual([], ets:lookup(?S_INDEX, {tag, Tag}))
    end,
    Indexes
  ).

indexes_global(IndexGroups)->
  ?NEW_SET([Tag || #index{tag = Tag} <- lists:append(IndexGroups)]).

assert_workers_global(Global)->
  lists:foreach(
    fun(N)->
      Worker = whereis(?NAME(N)),
      {state, _, _, _, WorkerGlobal, _WorkerVersion} = sys:get_state(Worker),
      ?assertEqual(gb_sets:to_list(Global), gb_sets:to_list(WorkerGlobal))
    end,
    ecomet_subscription_pool:get_workers()
  ).

assert_workers_queries(Expected)->
  lists:foreach(
    fun(N)->
      Worker = whereis(?NAME(N)),
      {state, _, _, WorkerQueries, _WorkerGlobal, _WorkerVersion} = sys:get_state(Worker),
      ?assertEqual(
        Expected,
        maps:map(
          fun(_Ref, {query, _DBs, _Conditions, _Fields, QueryClients, _Set})->
            maps:map(
              fun(_ClientID, ClientSubs)-> lists:sort(maps:keys(ClientSubs)) end,
              QueryClients
            )
          end,
          WorkerQueries
        )
      )
    end,
    ecomet_subscription_pool:get_workers()
  ).

assert_find_refs(Log, Global, ExpectedRefs)->
  ?assertEqual(
    ordsets:from_list(ExpectedRefs),
    ordsets:from_list(ecomet_subscription_query:find(Log, Global))
  ).

remove_one_tag(Set)->
  [_Tag|Rest] = gb_sets:to_list(Set),
  ?NEW_SET(Rest).

batch_subscribe(ID, Client, Field)->
  #subscribe{
    id = ID,
    client = Client,
    dbs = [root],
    read = fun maps:with/2,
    deps = [Field],
    % the queries share the first tag as production queries share .readgroups
    conditions = {'AND',[
      {<<"batch_shared">>,'=',<<"v">>},
      {Field,'=',<<"v">>}
    ]},
    params = #{
      stateless => true,
      no_feedback => false
    }
  }.

% The server is suspended, the request is queued in its mailbox
pending_subscribe(QueryServer, Subscription)->
  Parent = self(),
  Len0 = message_queue_len(QueryServer),
  Caller = spawn(fun()->
    Parent ! {self(), catch ecomet_subscription_query:subscribe(Subscription)}
  end),
  wait_message_queue_len(QueryServer, Len0 + 1),
  Caller.

pending_unsubscribe(QueryServer, Client, SubsID)->
  Len0 = message_queue_len(QueryServer),
  ecomet_subscription_query:unsubscribe(Client, SubsID),
  wait_message_queue_len(QueryServer, Len0 + 1).

pending_down(QueryServer, Client)->
  Len0 = message_queue_len(QueryServer),
  exit(Client, kill),
  wait_message_queue_len(QueryServer, Len0 + 1).

message_queue_len(PID)->
  {message_queue_len, Len} = erlang:process_info(PID, message_queue_len),
  Len.

wait_message_queue_len(PID, Len)->
  case message_queue_len(PID) of
    Len -> ok;
    _-> timer:sleep(1), wait_message_queue_len(PID, Len)
  end.

subscribe_result(Caller)->
  receive
    {Caller, Result}-> Result
  after 5000->
    timeout
  end.

assert_indexes_removed(Indexes, Ref)->
  lists:foreach(
    fun(#index{tag = Tag} = Index)->
      case ets:lookup(?S_INDEX, {tag, Tag}) of
        [{_, TagIndexes}]->
          ?assertEqual(false, maps:is_key(Index, TagIndexes)),
          Subscribers = lists:append(maps:values(TagIndexes)),
          ?assertEqual(false, ordsets:is_element(Ref, Subscribers));
        []->
          ok
      end
    end,
    Indexes
  ).

