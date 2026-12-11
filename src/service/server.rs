#[cfg(any(feature = "mio_06", feature = "mio_1"))]
use std::io;
use std::time::{Duration, Instant};

#[cfg(feature = "mio_06")]
use rustdds::mio::{Evented, Poll, PollOpt, Ready, Token};
#[cfg(feature = "mio_1")]
use rustdds::mio1;
use rustdds::{rpc::*, *};
#[allow(unused_imports)]
use log::{debug, error, info, warn};
use futures::{StreamExt, pin_mut, stream::FusedStream};

use crate::{
  error::{CreateResult, ReadError, ReadResult, WriteError, WriteResult},
  message::Message,
  message_info::MessageInfo,
  node::{MatchedEndpoints, Node},
  qos::QosProfile,
  service::*,
};

// --------------------------------------------
// --------------------------------------------
/// Server end of a ROS2 Service
pub struct Server<Req, Resp>
where
  Req: Message,
  Resp: Message,
{
  service_mapping: ServiceMapping,
  request_receiver: SimpleDataReaderR<RequestWrapper<Req>>,
  response_sender: DataWriterR<ResponseWrapper<Resp>>,
  matched_endpoints: MatchedEndpoints,
}

/// How long [`Server::async_send_response`] waits for the Response Writer to
/// match the Response Reader of the requesting Client, and how often it
/// checks. The same as rmw_cyclonedds (`rmw_send_response`); rmw_fastrtps
/// waits for the writer's reliability `max_blocking_time`, 100 ms by default.
const RESPONSE_READER_TIMEOUT: Duration = Duration::from_millis(100);
const RESPONSE_READER_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Whether two endpoints belong to the same remote participant, as far as a
/// request id lets us tell. Only the first 8 bytes are compared: with
/// `ServiceMapping::Cyclone` only those of the request id's `writer_guid`
/// come from the Client's DDS GUID (see `cyclone_unwrap`). DDS
/// implementations put host and process (or random) bytes there, so this
/// tells participants of different processes apart.
fn same_participant(a: GUID, b: GUID) -> bool {
  a.to_bytes()[..8] == b.to_bytes()[..8]
}

/// See [`Server::wait_for_response_reader`]. Returns whether `client` has a
/// matched Response Reader.
async fn wait_for_response_reader(
  matched: &MatchedEndpoints,
  request_reader: GUID,
  response_writer: GUID,
  client: GUID,
  timeout: Duration,
) -> bool {
  let is_client = |remote| same_participant(remote, client);
  if !matched.reader_has_writer(request_reader, is_client) {
    return false;
  }
  let give_up = Instant::now() + timeout;
  while !matched.writer_has_reader(response_writer, is_client) {
    if Instant::now() >= give_up {
      info!(
        "Response Writer {response_writer:?} has not matched a Response Reader of client \
         {client:?} after {timeout:?}; sending the response anyway"
      );
      return false;
    }
    futures_timer::Delay::new(RESPONSE_READER_POLL_INTERVAL).await;
  }
  true
}

impl<Req, Resp> Server<Req, Resp>
where
  Req: Message + 'static,
  Resp: Message + 'static,
{
  pub(crate) fn new(
    service_mapping: ServiceMapping,
    node: &mut Node,
    request_topic: &Topic,
    response_topic: &Topic,
    qos_request: Option<QosProfile>,
    qos_response: Option<QosProfile>,
  ) -> CreateResult<Self> {
    let request_receiver =
      node.create_simpledatareader
      ::<RequestWrapper<Req>, ServiceDeserializerAdapter<RequestWrapper<Req>>>(
        request_topic, qos_request)?;
    let response_sender = node
      .create_datawriter::<ResponseWrapper<Resp>, ServiceSerializerAdapter<ResponseWrapper<Resp>>>(
        response_topic,
        qos_response,
      )?;

    debug!(
      "Created new Server: requests={} response={}",
      request_topic.name(),
      response_topic.name()
    );

    Ok(Server::<Req, Resp> {
      service_mapping,
      request_receiver,
      response_sender,
      matched_endpoints: node.matched_endpoints(),
    })
  }

  /// Receive a request from Client.
  /// Returns `Ok(None)` if no new requests have arrived.
  pub fn receive_request(&self) -> ReadResult<Option<(RmwRequestId, Req)>> {
    self.request_receiver.drain_read_notifications();
    let dcc_rw: Option<no_key::DeserializedCacheChange<RequestWrapper<Req>>> =
      self.request_receiver.try_take_one()?;

    match dcc_rw {
      None => Ok(None),
      Some(dcc) => {
        let mi = MessageInfo::from(&dcc);
        let req_wrapper = dcc.into_value();
        let (ri, req) = req_wrapper.unwrap(self.service_mapping, &mi)?;
        Ok(Some((ri, req)))
      }
    } // match
  }

  /// Send response to request by Client.
  /// rmw_req_id identifies request being responded.
  ///
  /// Unlike [`Self::async_send_response`], this does not wait for the
  /// Client's Response Reader to be matched, so the response can be lost if
  /// it is sent right after the request arrived from a new Client.
  pub fn send_response(&self, rmw_req_id: RmwRequestId, response: Resp) -> WriteResult<(), ()> {
    let resp_wrapper = ResponseWrapper::<Resp>::new(
      self.service_mapping,
      rmw_req_id,
      RepresentationIdentifier::CDR_LE,
      response,
    )?;
    let write_opts = WriteOptionsBuilder::new()
      .source_timestamp(Timestamp::now()) // always add source timestamp
      .related_sample_identity(SampleIdentity::from(rmw_req_id))
      // TODO: Check if this is right. Cyclone mapping does not send
      // Related Sample Identity in
      // WriteOptions (QoS ParameterList), but within data payload.
      // But maybe it is not harmful to send it in both?
      .build();
    self
      .response_sender
      .write_with_options(resp_wrapper, write_opts)
      .map(|_| ())
      .map_err(|e| WriteError::from(e.forget_data())) // lose SampleIdentity
    // result
  }

  /// The request_id must be sent back with the response to identify which
  /// request and response belong together.
  pub async fn async_receive_request(&self) -> ReadResult<(RmwRequestId, Req)> {
    let dcc_stream = self.request_receiver.as_async_stream();
    pin_mut!(dcc_stream);

    match dcc_stream.next().await {
      Some(Err(e)) => Err(e.into()),
      Some(Ok(dcc)) => {
        let mi = MessageInfo::from(&dcc);
        let req_wrapper = dcc.into_value();
        let (ri, req) = req_wrapper.unwrap(self.service_mapping, &mi)?;
        debug!("async_receive_request: {ri:?}");
        Ok((ri, req))
      }
      // This should never occur, because topic do not "end".
      None => read_error_internal!("SimpleDataReader value stream unexpectedly ended!"),
    } // match
  }

  /// Returns a never-ending stream of (request_id, request)
  /// The request_id must be sent back with the response to identify which
  /// request and response belong together.
  pub fn receive_request_stream(
    &self,
  ) -> impl FusedStream<Item = ReadResult<(RmwRequestId, Req)>> + '_ {
    Box::pin(self.request_receiver.as_async_stream().then(
      move |dcc_r| async move {
        match dcc_r {
          Err(e) => Err(e.into()),
          Ok(dcc) => {
            let mi = MessageInfo::from(&dcc);
            let req_wrapper = dcc.into_value();
            debug!("receive_request_stream: messageinfo={mi:?}");
            req_wrapper.unwrap(self.service_mapping, &mi)
          }
        } // match
      }, // async
    ))
  }

  /// Waits until the Response Writer has matched a Response Reader of the
  /// Client that sent the request `rmw_req_id`, at most
  /// [`RESPONSE_READER_TIMEOUT`].
  ///
  /// Discovery is asymmetric: when a request arrives, the Client has matched
  /// our endpoints, but we may not have matched its Response Reader yet. A
  /// response written before then is not sent to that Reader, and with
  /// volatile durability not later either, so the Client never gets it.
  /// rmw_cyclonedds and rmw_fastrtps wait for the same before sending a
  /// response.
  ///
  /// Resolves at once if our Request Reader has not matched a Writer of
  /// that Client: then the Node has no Spinner recording matches, or the
  /// Client is gone.
  pub(crate) async fn wait_for_response_reader(&self, rmw_req_id: RmwRequestId) {
    wait_for_response_reader(
      &self.matched_endpoints,
      self.request_receiver.guid(),
      self.response_sender.guid(),
      GUID::from(rmw_req_id.writer_gid),
      RESPONSE_READER_TIMEOUT,
    )
    .await;
  }

  /// Asynchronous response sending.
  ///
  /// Before sending, waits (boundedly) until the requesting Client's
  /// Response Reader has been matched, so that the response is not lost to
  /// discovery: at most 100 ms, and only when the Client is new.
  pub async fn async_send_response(
    &self,
    rmw_req_id: RmwRequestId,
    response: Resp,
  ) -> WriteResult<(), ()> {
    let resp_wrapper = ResponseWrapper::<Resp>::new(
      self.service_mapping,
      rmw_req_id,
      RepresentationIdentifier::CDR_LE,
      response,
    )?;
    self.wait_for_response_reader(rmw_req_id).await;
    debug!("async_send_response: rmw_req_id = {rmw_req_id:?}");
    debug!(
      "async_send_response: related_sample_identity = {:?}",
      SampleIdentity::from(rmw_req_id)
    );
    let write_opts = WriteOptionsBuilder::new()
      .source_timestamp(Timestamp::now()) // always add source timestamp
      .related_sample_identity(SampleIdentity::from(rmw_req_id))
      // TODO: Check if this is right. Cyclone mapping does not send
      // Related Sample Identity in
      // WriteOptions (QoS ParameterList), but within data payload.
      // But maybe it is not harmful to send it in both?
      .build();
    self
      .response_sender
      .async_write_with_options(resp_wrapper, write_opts)
      .await
      .map(|_| ())
      .map_err(|e| WriteError::from(e.forget_data())) // lose SampleIdentity
    // result
  }
}

#[cfg(feature = "mio_06")]
impl<Req, Resp> Evented for Server<Req, Resp>
where
  Req: Message + 'static,
  Resp: Message + 'static,
{
  fn register(&self, poll: &Poll, token: Token, interest: Ready, opts: PollOpt) -> io::Result<()> {
    self.request_receiver.register(poll, token, interest, opts)
  }

  fn reregister(
    &self,
    poll: &Poll,
    token: Token,
    interest: Ready,
    opts: PollOpt,
  ) -> io::Result<()> {
    self
      .request_receiver
      .reregister(poll, token, interest, opts)
  }

  fn deregister(&self, poll: &Poll) -> io::Result<()> {
    self.request_receiver.deregister(poll)
  }
}

#[cfg(feature = "mio_1")]
impl<Req, Resp> mio1::event::Source for Server<Req, Resp>
where
  Req: Message + 'static,
  Resp: Message + 'static,
{
  fn register(
    &mut self,
    registry: &mio1::Registry,
    token: mio1::Token,
    interests: mio1::Interest,
  ) -> io::Result<()> {
    mio1::event::Source::register(&mut self.request_receiver, registry, token, interests)
  }

  fn reregister(
    &mut self,
    registry: &mio1::Registry,
    token: mio1::Token,
    interests: mio1::Interest,
  ) -> io::Result<()> {
    mio1::event::Source::reregister(&mut self.request_receiver, registry, token, interests)
  }

  fn deregister(&mut self, registry: &mio1::Registry) -> io::Result<()> {
    mio1::event::Source::deregister(&mut self.request_receiver, registry)
  }
}

#[cfg(test)]
mod tests {
  use futures::{FutureExt, executor::block_on};

  use super::*;

  fn request_reader() -> GUID {
    GUID::from_bytes([1; 16])
  }

  fn response_writer() -> GUID {
    GUID::from_bytes([2; 16])
  }

  // An endpoint of the participant whose prefix starts with `participant`.
  fn endpoint(participant: u8, rest: u8) -> GUID {
    let mut bytes = [rest; 16];
    bytes[..8].fill(participant);
    GUID::from_bytes(bytes)
  }

  #[test]
  fn a_cyclone_request_id_identifies_the_participant() {
    // `cyclone_unwrap` keeps the first 8 bytes of the request writer's GUID.
    let request_writer = endpoint(7, 1);
    let mut request_id = endpoint(7, 9).to_bytes();
    request_id[..8].copy_from_slice(&request_writer.to_bytes()[..8]);
    let client = GUID::from_bytes(request_id);
    assert!(same_participant(endpoint(7, 3), client));
    assert!(!same_participant(endpoint(8, 3), client));
  }

  #[test]
  fn an_unknown_client_is_not_waited_for() {
    let matched = MatchedEndpoints::default();
    let wait = wait_for_response_reader(
      &matched,
      request_reader(),
      response_writer(),
      endpoint(7, 1),
      Duration::from_secs(60),
    );
    assert_eq!(wait.now_or_never(), Some(false));
  }

  #[test]
  fn a_matched_response_reader_ends_the_wait() {
    let matched = MatchedEndpoints::default();
    matched.add_reader_match(request_reader(), endpoint(7, 1));
    // The Response Reader of another client does not count.
    matched.add_writer_match(response_writer(), endpoint(8, 2));
    let mut wait = Box::pin(wait_for_response_reader(
      &matched,
      request_reader(),
      response_writer(),
      endpoint(7, 9),
      Duration::from_secs(60),
    ));
    assert_eq!((&mut wait).now_or_never(), None);

    matched.add_writer_match(response_writer(), endpoint(7, 2));
    assert!(block_on(wait));
  }

  #[test]
  fn the_wait_gives_up_after_the_timeout() {
    let matched = MatchedEndpoints::default();
    matched.add_reader_match(request_reader(), endpoint(7, 1));
    let start = Instant::now();
    let wait = wait_for_response_reader(
      &matched,
      request_reader(),
      response_writer(),
      endpoint(7, 9),
      Duration::from_millis(50),
    );
    assert!(!block_on(wait));
    assert!(start.elapsed() >= Duration::from_millis(50));
  }
}
