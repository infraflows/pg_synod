//! Inbound gRPC services: `raft.v1.RaftService`, `synod.v1.AdminService` and
//! `synod.v1.NodeService`.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use cluster::{ClusterState, Command, Phase, TransitionKind};
use openraft::async_runtime::WatchReceiver;
use openraft::raft::{AppendEntriesRequest, TransferLeaderRequest, VoteRequest};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use protocol::convert::{admin_state_from_i32, role_from_i32, sync_mode_from_i32};
use protocol::raft::v1 as raftpb;
use protocol::raft::v1::raft_service_server::{RaftService, RaftServiceServer};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use protocol::synod::v1::admin_service_server::{AdminService, AdminServiceServer};
use protocol::synod::v1::node_service_client::NodeServiceClient;
use protocol::synod::v1::node_service_server::{NodeService, NodeServiceServer};
use protocol::{MIN_PROTOCOL_VERSION, PROTOCOL_VERSION};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

use crate::codec::{self, AppendReply};
use crate::node::{CommitProbe, Inner, Route};

/// How long GetStatus waits for the leader before answering from local state.
const STATUS_FORWARD_TIMEOUT: Duration = Duration::from_secs(2);
use crate::types::TypeConfig;

pub(crate) async fn serve(
    inner: Arc<Inner>,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    let mut builder = tonic::transport::Server::builder();
    if let Some(tls) = inner.transport.server_tls() {
        builder = builder.tls_config(tls)?;
    }
    // Every service checks the cluster secret, when there is one, before anything else.
    let verifier = inner.transport.verifier();
    builder
        .add_service(RaftServiceServer::with_interceptor(
            RaftServer(inner.clone()),
            verifier.clone(),
        ))
        .add_service(AdminServiceServer::with_interceptor(
            AdminServer(inner.clone()),
            verifier.clone(),
        ))
        .add_service(NodeServiceServer::with_interceptor(
            NodeServer(inner),
            verifier,
        ))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}

fn check_version(version: u32) -> Result<(), Status> {
    if (MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&version) {
        Ok(())
    } else {
        Err(Status::failed_precondition(format!(
            "protocol version {version} is not supported \
             ({MIN_PROTOCOL_VERSION} to {PROTOCOL_VERSION} are)"
        )))
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Status> {
    codec::decode(bytes).map_err(|e| Status::invalid_argument(e.to_string()))
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>, Status> {
    codec::encode(value).map_err(|e| Status::internal(e.to_string()))
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

struct RaftServer(Arc<Inner>);

impl RaftServer {
    /// Rejects incompatible senders and requests addressed to a different node.
    fn check(&self, header: Option<&raftpb::RaftHeader>) -> Result<(), Status> {
        let header = header.ok_or_else(|| Status::invalid_argument("missing header"))?;
        check_version(header.protocol_version)?;
        if header.target_node_id != self.0.id {
            return Err(Status::failed_precondition(format!(
                "request for node {} reached node {}",
                header.target_node_id, self.0.id
            )));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl RaftService for RaftServer {
    async fn append_entries(
        &self,
        request: Request<raftpb::AppendEntriesRequest>,
    ) -> Result<Response<raftpb::AppendEntriesResponse>, Status> {
        let request = request.into_inner();
        self.check(request.header.as_ref())?;
        let rpc: AppendEntriesRequest<TypeConfig> = decode(&request.payload)?;
        let result = self.0.raft.append_entries(rpc).await.map_err(internal)?;
        let payload = encode(&AppendReply::from(result))?;
        Ok(Response::new(raftpb::AppendEntriesResponse { payload }))
    }

    async fn vote(
        &self,
        request: Request<raftpb::VoteRequest>,
    ) -> Result<Response<raftpb::VoteResponse>, Status> {
        let request = request.into_inner();
        self.check(request.header.as_ref())?;
        let rpc: VoteRequest<TypeConfig> = decode(&request.payload)?;
        let reply = self.0.raft.vote(rpc).await.map_err(internal)?;
        Ok(Response::new(raftpb::VoteResponse {
            payload: encode(&reply)?,
        }))
    }

    async fn pre_vote(
        &self,
        request: Request<raftpb::PreVoteRequest>,
    ) -> Result<Response<raftpb::PreVoteResponse>, Status> {
        let request = request.into_inner();
        self.check(request.header.as_ref())?;
        let rpc: VoteRequest<TypeConfig> = decode(&request.payload)?;
        let reply = self.0.raft.pre_vote(rpc).await.map_err(internal)?;
        Ok(Response::new(raftpb::PreVoteResponse {
            payload: encode(&reply)?,
        }))
    }

    async fn full_snapshot(
        &self,
        request: Request<raftpb::FullSnapshotRequest>,
    ) -> Result<Response<raftpb::FullSnapshotResponse>, Status> {
        let request = request.into_inner();
        self.check(request.header.as_ref())?;
        let (vote, meta, data): (VoteOf<TypeConfig>, SnapshotMetaOf<TypeConfig>, Vec<u8>) =
            decode(&request.payload)?;
        let snapshot = SnapshotOf::<TypeConfig, Vec<u8>> {
            meta,
            snapshot: data,
        };
        let reply = self
            .0
            .raft
            .install_full_snapshot(vote, snapshot)
            .await
            .map_err(internal)?;
        Ok(Response::new(raftpb::FullSnapshotResponse {
            payload: encode(&reply)?,
        }))
    }

    async fn transfer_leader(
        &self,
        request: Request<raftpb::TransferLeaderRequest>,
    ) -> Result<Response<raftpb::TransferLeaderResponse>, Status> {
        let request = request.into_inner();
        self.check(request.header.as_ref())?;
        let rpc: TransferLeaderRequest<TypeConfig> = decode(&request.payload)?;
        let reply = self
            .0
            .raft
            .handle_transfer_leader(rpc)
            .await
            .map_err(internal)?;
        Ok(Response::new(raftpb::TransferLeaderResponse {
            payload: encode(&reply)?,
        }))
    }
}

struct AdminServer(Arc<Inner>);

fn member_from(member: Option<pb::Member>) -> Result<cluster::Member, Status> {
    let member = member.ok_or_else(|| Status::invalid_argument("missing member"))?;
    cluster::Member::try_from(member).map_err(|e| Status::invalid_argument(e.to_string()))
}

fn bad_request(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}

#[tonic::async_trait]
impl AdminService for AdminServer {
    async fn bootstrap(
        &self,
        request: Request<pb::BootstrapRequest>,
    ) -> Result<Response<pb::BootstrapResponse>, Status> {
        let request = request.into_inner();
        let member = member_from(request.member)?;
        let timeline = cluster::TimelineId(request.timeline);
        let upstream = request.upstream.map(cluster::Upstream::from);
        let settings = request.settings.into_iter().collect();
        self.0
            .bootstrap(request.cluster_id, member, timeline, upstream, settings)
            .await?;
        Ok(Response::new(pb::BootstrapResponse {}))
    }

    async fn get_status(
        &self,
        _request: Request<pb::GetStatusRequest>,
    ) -> Result<Response<pb::GetStatusResponse>, Status> {
        // Heartbeats only reach the leader, so ask it for member status when possible.
        if let Route::Leader(addr) = self.0.route() {
            let call = async {
                let mut client = AdminServiceClient::new(self.0.channel(&addr)?);
                Ok::<_, crate::Error>(client.get_status(pb::GetStatusRequest {}).await?)
            };
            if let Ok(Ok(reply)) = tokio::time::timeout(STATUS_FORWARD_TIMEOUT, call).await {
                return Ok(reply);
            }
        }
        let state = self.0.state.borrow().clone();
        let leader = self.0.raft.metrics().borrow_watched().current_leader;
        Ok(Response::new(status_response(
            &state,
            leader,
            &self.0.peer_statuses(),
        )))
    }

    async fn add_member(
        &self,
        request: Request<pb::AddMemberRequest>,
    ) -> Result<Response<pb::AddMemberResponse>, Status> {
        self.0
            .add_member(member_from(request.into_inner().member)?)
            .await?;
        Ok(Response::new(pb::AddMemberResponse {}))
    }

    async fn remove_member(
        &self,
        request: Request<pb::RemoveMemberRequest>,
    ) -> Result<Response<pb::RemoveMemberResponse>, Status> {
        self.0
            .remove_member(cluster::NodeId(request.into_inner().id))
            .await?;
        Ok(Response::new(pb::RemoveMemberResponse {}))
    }

    async fn set_role(
        &self,
        request: Request<pb::SetRoleRequest>,
    ) -> Result<Response<pb::SetRoleResponse>, Status> {
        let request = request.into_inner();
        let role = role_from_i32(request.role).map_err(bad_request)?;
        self.0.set_role(cluster::NodeId(request.id), role).await?;
        Ok(Response::new(pb::SetRoleResponse {}))
    }

    async fn set_admin_state(
        &self,
        request: Request<pb::SetAdminStateRequest>,
    ) -> Result<Response<pb::SetAdminStateResponse>, Status> {
        let request = request.into_inner();
        let admin = admin_state_from_i32(request.admin).map_err(bad_request)?;
        self.0
            .propose(Command::SetAdmin {
                id: cluster::NodeId(request.id),
                admin,
            })
            .await?;
        Ok(Response::new(pb::SetAdminStateResponse {}))
    }

    async fn set_weight(
        &self,
        request: Request<pb::SetWeightRequest>,
    ) -> Result<Response<pb::SetWeightResponse>, Status> {
        let request = request.into_inner();
        let weight = u8::try_from(request.weight).map_err(bad_request)?;
        self.0
            .propose(Command::SetWeight {
                id: cluster::NodeId(request.id),
                weight,
            })
            .await?;
        Ok(Response::new(pb::SetWeightResponse {}))
    }

    async fn switchover(
        &self,
        request: Request<pb::SwitchoverRequest>,
    ) -> Result<Response<pb::SwitchoverResponse>, Status> {
        let target = cluster::NodeId(request.into_inner().target_id);
        let term = self.0.state.borrow().latest_term().next();
        self.0
            .propose(Command::BeginSwitchover { term, target })
            .await?;
        Ok(Response::new(pb::SwitchoverResponse { term: term.0 }))
    }

    async fn set_setting(
        &self,
        request: Request<pb::SetSettingRequest>,
    ) -> Result<Response<pb::SetSettingResponse>, Status> {
        let request = request.into_inner();
        self.0
            .propose(Command::SetSetting {
                name: request.name,
                value: request.value,
            })
            .await?;
        Ok(Response::new(pb::SetSettingResponse {}))
    }

    async fn set_zone(
        &self,
        request: Request<pb::SetZoneRequest>,
    ) -> Result<Response<pb::SetZoneResponse>, Status> {
        let request = request.into_inner();
        self.0
            .propose(Command::SetZone {
                id: cluster::NodeId(request.id),
                zone: request.zone,
            })
            .await?;
        Ok(Response::new(pb::SetZoneResponse {}))
    }

    async fn set_zone_priority(
        &self,
        request: Request<pb::SetZonePriorityRequest>,
    ) -> Result<Response<pb::SetZonePriorityResponse>, Status> {
        let priority = request.into_inner().priority.unwrap_or_default();
        self.0
            .propose(Command::SetZonePriority(cluster::ZonePriority {
                zones: priority.zones,
                failback_after_ms: Some(priority.failback_after_ms).filter(|ms| *ms > 0),
            }))
            .await?;
        Ok(Response::new(pb::SetZonePriorityResponse {}))
    }

    async fn set_sync_mode(
        &self,
        request: Request<pb::SetSyncModeRequest>,
    ) -> Result<Response<pb::SetSyncModeResponse>, Status> {
        let mode = sync_mode_from_i32(request.into_inner().mode).map_err(bad_request)?;
        self.0.propose(Command::SetSyncMode { mode }).await?;
        Ok(Response::new(pb::SetSyncModeResponse {}))
    }

    async fn set_failover_paused(
        &self,
        request: Request<pb::SetFailoverPausedRequest>,
    ) -> Result<Response<pb::SetFailoverPausedResponse>, Status> {
        let paused = request.into_inner().paused;
        self.0
            .propose(Command::SetFailoverPaused { paused })
            .await?;
        Ok(Response::new(pb::SetFailoverPausedResponse {}))
    }

    async fn begin_restart(
        &self,
        request: Request<pb::BeginRestartRequest>,
    ) -> Result<Response<pb::BeginRestartResponse>, Status> {
        let members: Vec<cluster::NodeId> = request
            .into_inner()
            .member_ids
            .into_iter()
            .map(cluster::NodeId)
            .collect();
        // The order from this node's state, as the leader computes it: this node may apply the
        // command only after the reply.
        let order = self
            .0
            .state
            .borrow()
            .restart_order(&members)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        self.0.propose(Command::BeginRestart { members }).await?;
        Ok(Response::new(pb::BeginRestartResponse {
            member_ids: order.iter().map(|id| id.0).collect(),
        }))
    }

    async fn set_upstream(
        &self,
        request: Request<pb::SetUpstreamRequest>,
    ) -> Result<Response<pb::SetUpstreamResponse>, Status> {
        let upstream = request.into_inner().upstream.map(cluster::Upstream::from);
        self.0.propose(Command::SetUpstream { upstream }).await?;
        Ok(Response::new(pb::SetUpstreamResponse {}))
    }

    async fn set_external_slot(
        &self,
        request: Request<pb::SetExternalSlotRequest>,
    ) -> Result<Response<pb::SetExternalSlotResponse>, Status> {
        let request = request.into_inner();
        let slot_name = cluster::render::external_slot_name(&request.name);
        self.0
            .propose(Command::SetExternalSlot {
                name: request.name,
                present: request.present,
            })
            .await?;
        Ok(Response::new(pb::SetExternalSlotResponse { slot_name }))
    }

    async fn cancel_restart(
        &self,
        _request: Request<pb::CancelRestartRequest>,
    ) -> Result<Response<pb::CancelRestartResponse>, Status> {
        self.0.propose(Command::CancelRestart).await?;
        Ok(Response::new(pb::CancelRestartResponse {}))
    }
}

/// Builds the GetStatus reply from the replicated cluster state.
///
/// `peers` holds the latest heartbeat per node as (milliseconds since it arrived, status).
pub fn status_response(
    state: &ClusterState,
    raft_leader: Option<u64>,
    peers: &BTreeMap<u64, (u64, pb::NodeStatus)>,
) -> pb::GetStatusResponse {
    let sync_config = |c: &cluster::SyncConfig| pb::SyncConfig {
        version: c.version,
        standby_ids: c.standbys.iter().map(|id| id.0).collect(),
        k: u32::try_from(c.k).unwrap_or(u32::MAX),
        rendered: cluster::render::synchronous_standby_names(c, &state.members),
    };
    pb::GetStatusResponse {
        cluster_id: state.cluster_id.clone().unwrap_or_default(),
        members: state
            .members
            .values()
            .map(|m| {
                let peer = peers.get(&m.id.0);
                pb::MemberStatus {
                    member: Some(m.clone().into()),
                    status: peer.map(|(_, status)| status.clone()),
                    last_seen_ms: peer.map_or(0, |(age, _)| *age),
                }
            })
            .collect(),
        epoch: state.epoch.as_ref().map(|e| pb::Epoch {
            primary_id: e.primary.0,
            term: e.term.0,
            timeline: e.timeline.0,
        }),
        sync: state.sync.as_ref().map(|s| pb::SyncStatus {
            current: Some(sync_config(&s.current)),
            unconfirmed: s.unconfirmed.iter().map(sync_config).collect(),
            mode: pb::SyncMode::from(state.sync_mode).into(),
            degraded: state.sync_degraded,
        }),
        transition: state.transition.as_ref().map(|t| {
            let (phase, winner) = match t.phase {
                Phase::Draining => (pb::TransitionPhase::Draining, 0),
                Phase::Collecting => (pb::TransitionPhase::Collecting, 0),
                Phase::Promoting { winner, .. } => (pb::TransitionPhase::Promoting, winner.0),
            };
            pb::TransitionStatus {
                term: t.term.0,
                from_id: t.from.0,
                switchover_target_id: match t.kind {
                    TransitionKind::Switchover { target } => target.0,
                    TransitionKind::Failover => 0,
                },
                phase: phase.into(),
                reports: t
                    .reports
                    .iter()
                    .map(|(id, p)| (id.0, (*p).into()))
                    .collect(),
                winner_id: winner,
            }
        }),
        raft_leader_id: raft_leader.unwrap_or(0),
        cluster_level: state.level(),
        failover_paused: state.failover_paused,
        upstream: state.upstream.clone().map(pb::Upstream::from),
        archived_lsn: state.archived.map(|l| l.0),
        external_slots: state
            .external_slots
            .iter()
            .map(|(name, lsn)| {
                (
                    cluster::render::external_slot_name(name),
                    lsn.map_or(0, |l| l.0),
                )
            })
            .collect(),
        restart: state.restart.as_ref().map(|r| pb::RestartStatus {
            id: r.id,
            remaining_ids: r.remaining.iter().map(|id| id.0).collect(),
            current_id: r.current.map_or(0, |id| id.0),
        }),
        settings: state
            .settings
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        zone_priority: Some(pb::ZonePriority {
            zones: state.zone_priority.zones.clone(),
            failback_after_ms: state.zone_priority.failback_after_ms.unwrap_or(0),
        }),
    }
}

struct NodeServer(Arc<Inner>);

#[tonic::async_trait]
impl NodeService for NodeServer {
    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatResponse>, Status> {
        let request = request.into_inner();
        check_version(request.protocol_version)?;
        let status = request
            .status
            .ok_or_else(|| Status::invalid_argument("missing status"))?;
        Ok(Response::new(
            self.0.accept_heartbeat(request.node_id, status).await?,
        ))
    }

    async fn propose(
        &self,
        request: Request<pb::ProposeRequest>,
    ) -> Result<Response<pb::ProposeResponse>, Status> {
        let request = request.into_inner();
        check_version(request.protocol_version)?;
        let command: Command = codec::decode_json(&request.command)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let rejected_reason = match self.0.propose(command).await {
            Ok(()) => String::new(),
            Err(crate::Error::Rejected(reason)) => reason,
            Err(e) => return Err(e.into()),
        };
        Ok(Response::new(pb::ProposeResponse { rejected_reason }))
    }

    async fn get_commit_position(
        &self,
        request: Request<pb::GetCommitPositionRequest>,
    ) -> Result<Response<pb::GetCommitPositionResponse>, Status> {
        let request = request.into_inner();
        check_version(request.protocol_version)?;
        let position = self.0.commit_position(request.forwarded).await?;
        Ok(Response::new(pb::GetCommitPositionResponse {
            position: Some(position),
        }))
    }
}

impl Inner {
    /// The primary's commit position: answered here while this node is the primary and holds
    /// its lease, otherwise asked of the primary unless the request was `forwarded` already.
    pub(crate) async fn commit_position(&self, forwarded: bool) -> Result<pb::WalPosition, Status> {
        let state = self.state.borrow().clone();
        if state.transition.is_some() {
            return Err(Status::unavailable("a primary change is in progress"));
        }
        let Some(epoch) = state.epoch.clone() else {
            return Err(Status::unavailable("the cluster has no primary yet"));
        };
        if epoch.primary.0 == self.id && state.upstream.is_some() {
            // A standby cluster commits nothing itself: everything it has is what its standby
            // leader received from the upstream, so reads wait for that.
            return self
                .fresh_local_status()
                .and_then(|s| s.position)
                .ok_or_else(|| Status::unavailable("the standby leader reports no position"));
        }
        if epoch.primary.0 == self.id {
            // Without a lease another member may already have been elected, and this node's
            // commits would miss the new primary's.
            if !self.lease_valid() {
                return Err(Status::unavailable("the primary does not hold its lease"));
            }
            let Some(lsn) = self.commit_probe.as_ref().and_then(CommitProbe::read) else {
                return Err(Status::unavailable(
                    "the primary has not published its commit position yet",
                ));
            };
            return Ok(pb::WalPosition {
                timeline: epoch.timeline.0,
                lsn,
            });
        }
        if forwarded {
            return Err(Status::unavailable(
                "forwarded to a member that is not the primary",
            ));
        }
        let Some(primary) = state.members.get(&epoch.primary) else {
            return Err(Status::unavailable("the primary is not a member"));
        };
        let mut client = NodeServiceClient::new(self.channel(&primary.raft_addr)?);
        let request = pb::GetCommitPositionRequest {
            protocol_version: PROTOCOL_VERSION,
            forwarded: true,
        };
        let reply = client.get_commit_position(request).await?.into_inner();
        reply
            .position
            .ok_or_else(|| Status::internal("the primary's reply has no position"))
    }
}
