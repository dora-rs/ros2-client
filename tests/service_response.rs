//! A Server's response reaches a Client in another participant, and
//! `Server::async_send_response` recognizes that Client's Response Reader
//! instead of waiting out its timeout.
#![cfg(feature = "dds")]

use std::time::{Duration, Instant};

use futures::future::{Either, select};
use serde::{Deserialize, Serialize};
use ros2_client::{
  Context, Message, Name, Node, NodeName, NodeOptions, QosProfile, ServiceMapping, ServiceTypeName,
  qos::{Durability, History, WhenFull},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AddTwoIntsRequest {
  a: i64,
  b: i64,
}
impl Message for AddTwoIntsRequest {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AddTwoIntsResponse {
  sum: i64,
}
impl Message for AddTwoIntsResponse {}

fn qos() -> QosProfile {
  QosProfile::publisher_default()
    .reliability_reliable(WhenFull::DEFAULT)
    .durability(Durability::Volatile)
    .history(History::KeepLast { depth: 10 })
}

// A Node in its own participant, with a running Spinner.
fn node(name: &str) -> Node {
  let mut node = Context::new()
    .unwrap()
    .new_node(NodeName::new("/", name).unwrap(), NodeOptions::new())
    .unwrap();
  smol::spawn(node.spinner().unwrap().spin()).detach();
  node
}

#[test]
fn response_waits_only_until_the_client_is_matched() {
  // Each test run gets its own service, so parallel runs do not interfere.
  let service = format!("add_two_ints_{}", std::process::id());
  let service_name = Name::new("/", &service).unwrap();
  let service_type = ServiceTypeName::new("example_interfaces", "AddTwoInts");

  let mut server_node = node("response_test_server");
  let server = server_node
    .create_server::<AddTwoIntsRequest, AddTwoIntsResponse>(
      ServiceMapping::Cyclone,
      &service_name,
      &service_type,
      qos(),
      qos(),
    )
    .unwrap();
  let mut client_node = node("response_test_client");
  let client = client_node
    .create_client::<AddTwoIntsRequest, AddTwoIntsResponse>(
      ServiceMapping::Cyclone,
      &service_name,
      &service_type,
      qos(),
      qos(),
    )
    .unwrap();

  let serve = async {
    let (req_id, request) = server.async_receive_request().await.unwrap();
    let start = Instant::now();
    server
      .async_send_response(
        req_id,
        AddTwoIntsResponse {
          sum: request.a + request.b,
        },
      )
      .await
      .unwrap();
    start.elapsed()
  };
  let call = async {
    client.wait_for_service(&client_node).await;
    client
      .async_call_service(AddTwoIntsRequest { a: 2, b: 3 })
      .await
      .unwrap()
  };

  let test = async {
    let (send_time, response) = futures::join!(serve, call);
    assert_eq!(response.sum, 5);
    // The Client was matched before it could send its request, so the
    // response is sent well before the one-second give-up time.
    assert!(
      send_time < Duration::from_millis(900),
      "sending the response took {send_time:?}"
    );
  };
  let timeout = smol::Timer::after(Duration::from_secs(30));
  match smol::block_on(select(Box::pin(test), timeout)) {
    Either::Left(_) => {}
    Either::Right(_) => panic!("the service call did not complete"),
  }
}
