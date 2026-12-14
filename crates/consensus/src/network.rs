//! Outbound Raft RPCs over tonic (`raft.v1.RaftService`).

use std::future::Future;
use std::time::Duration;

use crate::transport::Channel;
use openraft::error::{NetworkError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{AnyError, BasicNode, OptionalSend};
use protocol::PROTOCOL_VERSION;
use protocol::raft::v1 as pb;
use protocol::raft::v1::raft_service_client::RaftServiceClient;

use crate::codec::{self, AppendReply};
use crate::transport::Transport;
use crate::types::{NodeId, TypeConfig};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);

/// Creates one [`PeerClient`] per target node.
#[derive(Debug, Clone, Default)]
pub struct NetworkFactory {
    transport: Transport,
}

impl NetworkFactory {
    pub fn new(transport: Transport) -> Self {
        NetworkFactory { transport }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = PeerClient;

    async fn new_client(&mut self, target: NodeId, node: &BasicNode) -> PeerClient {
        PeerClient {
            target,
            addr: node.addr.clone(),
            transport: self.transport.clone(),
            client: None,
        }
    }
}

/// Raft RPC client for one peer. Connects lazily, on the first request.
pub struct PeerClient {
    target: NodeId,
    addr: String,
    transport: Transport,
    client: Option<RaftServiceClient<Channel>>,
}

/// The error kinds a call can fail with, before conversion into openraft's error types.
enum CallError {
    /// The peer could not be reached; openraft backs off before retrying.
    Unreachable(AnyError),
    /// The peer answered with an error or an undecodable reply.
    Network(AnyError),
}

impl CallError {
    fn from_status(status: tonic::Status) -> Self {
        match status.code() {
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => {
                CallError::Unreachable(AnyError::new(&status))
            }
            _ => CallError::Network(AnyError::new(&status)),
        }
    }

    fn rpc(self) -> RPCError<TypeConfig> {
        match self {
            CallError::Unreachable(e) => RPCError::Unreachable(Unreachable::new(&e)),
            CallError::Network(e) => RPCError::Network(NetworkError::new(&e)),
        }
    }

    fn streaming(self) -> StreamingError<TypeConfig> {
        match self {
            CallError::Unreachable(e) => StreamingError::Unreachable(Unreachable::new(&e)),
            CallError::Network(e) => StreamingError::Network(NetworkError::new(&e)),
        }
    }
}

impl PeerClient {
    fn client(&mut self) -> Result<RaftServiceClient<Channel>, CallError> {
        if self.client.is_none() {
            let endpoint = self
                .transport
                .endpoint(&self.addr)
                .map_err(|e| CallError::Unreachable(AnyError::error(e)))?
                .connect_timeout(CONNECT_TIMEOUT);
            let channel = self.transport.authenticated(endpoint.connect_lazy());
            self.client = Some(RaftServiceClient::new(channel));
        }
        Ok(self.client.clone().expect("client was just set"))
    }

    fn header(&self) -> Option<pb::RaftHeader> {
        Some(pb::RaftHeader {
            protocol_version: PROTOCOL_VERSION,
            target_node_id: self.target,
        })
    }
}

fn request<T>(message: T, option: &RPCOption) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    request.set_timeout(option.soft_ttl());
    request
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, CallError> {
    codec::encode(value).map_err(|e| CallError::Network(AnyError::new(&e)))
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, CallError> {
    codec::decode(bytes).map_err(|e| CallError::Network(AnyError::new(&e)))
}

impl PeerClient {
    async fn call_append(
        &mut self,
        rpc: &AppendEntriesRequest<TypeConfig>,
        option: &RPCOption,
    ) -> Result<AppendResult<TypeConfig>, CallError> {
        let message = pb::AppendEntriesRequest {
            header: self.header(),
            payload: encode(rpc)?,
        };
        let reply = self
            .client()?
            .append_entries(request(message, option))
            .await
            .map_err(CallError::from_status)?;
        Ok(decode::<AppendReply>(&reply.into_inner().payload)?.into())
    }

    async fn call_vote(
        &mut self,
        rpc: &VoteRequest<TypeConfig>,
        option: &RPCOption,
        pre_vote: bool,
    ) -> Result<VoteResponse<TypeConfig>, CallError> {
        let header = self.header();
        let payload = encode(rpc)?;
        let mut client = self.client()?;
        let reply = if pre_vote {
            let request = request(pb::PreVoteRequest { header, payload }, option);
            client
                .pre_vote(request)
                .await
                .map(|r| r.into_inner().payload)
        } else {
            let request = request(pb::VoteRequest { header, payload }, option);
            client.vote(request).await.map(|r| r.into_inner().payload)
        };
        decode(&reply.map_err(CallError::from_status)?)
    }

    async fn call_snapshot(
        &mut self,
        vote: &VoteOf<TypeConfig>,
        snapshot: &SnapshotOf<TypeConfig, Vec<u8>>,
        option: &RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, CallError> {
        let payload = encode(&(vote, &snapshot.meta, &snapshot.snapshot))?;
        let message = pb::FullSnapshotRequest {
            header: self.header(),
            payload,
        };
        let reply = self
            .client()?
            .full_snapshot(request(message, option))
            .await
            .map_err(CallError::from_status)?;
        decode(&reply.into_inner().payload)
    }

    async fn call_transfer_leader(
        &mut self,
        req: &TransferLeaderRequest<TypeConfig>,
        option: &RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, CallError> {
        let message = pb::TransferLeaderRequest {
            header: self.header(),
            payload: encode(req)?,
        };
        let reply = self
            .client()?
            .transfer_leader(request(message, option))
            .await
            .map_err(CallError::from_status)?;
        decode(&reply.into_inner().payload)
    }
}

impl RaftNetworkV2<TypeConfig> for PeerClient {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        self.call_append(&rpc, &option)
            .await
            .map_err(CallError::rpc)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call_vote(&rpc, &option, false)
            .await
            .map_err(CallError::rpc)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call_vote(&rpc, &option, true)
            .await
            .map_err(CallError::rpc)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        tokio::select! {
            result = self.call_snapshot(&vote, &snapshot, &option) => {
                result.map_err(CallError::streaming)
            }
            closed = cancel => Err(StreamingError::Closed(closed)),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call_transfer_leader(&req, &option)
            .await
            .map_err(CallError::rpc)
    }
}
