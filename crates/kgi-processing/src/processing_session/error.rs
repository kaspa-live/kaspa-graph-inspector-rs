use std::sync::Arc;

use kgi_model::lifecycle::{Component, ComponentFault, FaultDisposition, FaultKind, OwnershipFault, RecoveryMode};
use kgi_node::rpc::NotificationFault;

use super::{marker::MarkerHandoffError, synchronization::SynchronizationControlError};
use crate::{block_processor::BlockProcessorControlError, vspc_processor::VspcProcessorControlError};

pub(super) fn invalid_lifecycle(diagnostic: impl Into<Arc<str>>) -> ComponentFault {
    ownership_fault(OwnershipFault::InvalidLifecycleControl, diagnostic)
}

pub(super) fn block_control(error: BlockProcessorControlError) -> ComponentFault {
    match error {
        BlockProcessorControlError::Rejected(fault) => fault,
        BlockProcessorControlError::ControlUnavailable | BlockProcessorControlError::AcknowledgementLost => {
            ownership_fault(OwnershipFault::InternalControlPathLost, error.to_string())
        }
        BlockProcessorControlError::WorkerJoinFailed => {
            ownership_fault(OwnershipFault::UnexpectedWorkerTermination, error.to_string())
        }
    }
}

pub(super) fn vspc_control(error: VspcProcessorControlError) -> ComponentFault {
    match error {
        VspcProcessorControlError::Rejected(fault) => fault,
        VspcProcessorControlError::ControlUnavailable | VspcProcessorControlError::AcknowledgementLost => {
            ownership_fault(OwnershipFault::InternalControlPathLost, error.to_string())
        }
        VspcProcessorControlError::WorkerJoinFailed => ownership_fault(OwnershipFault::UnexpectedWorkerTermination, error.to_string()),
    }
}

pub(super) fn managed_component_unavailable(component: Component) -> ComponentFault {
    ComponentFault {
        source: component,
        disposition: FaultDisposition::Fatal,
        kind: FaultKind::Ownership(OwnershipFault::ManagedComponentUnavailable),
        diagnostic: Arc::from("component event path closed while the processing session was active"),
    }
}

pub(super) fn unexpected_worker_termination(diagnostic: impl Into<Arc<str>>) -> ComponentFault {
    ownership_fault(OwnershipFault::UnexpectedWorkerTermination, diagnostic)
}

pub(super) fn marker_handoff(result: Result<(), MarkerHandoffError>) -> Result<(), ComponentFault> {
    match result {
        Ok(()) | Err(MarkerHandoffError::ReceiverClosed) => Ok(()),
        Err(MarkerHandoffError::CommandPathClosed) => {
            Err(ownership_fault(OwnershipFault::InternalControlPathLost, "lifecycle-marker worker stopped accepting commands"))
        }
        Err(MarkerHandoffError::InvalidState) => Err(invalid_lifecycle("lifecycle-marker command is invalid in the current state")),
    }
}

pub(super) fn synchronization_control(error: SynchronizationControlError) -> ComponentFault {
    match error {
        SynchronizationControlError::InvalidState => {
            invalid_lifecycle("synchronization Catchup activation is invalid in the current state")
        }
        SynchronizationControlError::ControlUnavailable => {
            ownership_fault(OwnershipFault::InternalControlPathLost, "synchronization task stopped accepting lifecycle control")
        }
        SynchronizationControlError::WorkerJoinFailed => {
            ownership_fault(OwnershipFault::UnexpectedWorkerTermination, "synchronization task could not be joined at Live")
        }
    }
}

pub(super) fn premature_catchup() -> ComponentFault {
    ComponentFault {
        source: Component::ProcessingSession,
        disposition: FaultDisposition::Require(RecoveryMode::Resync),
        kind: FaultKind::ReconciliationFailed,
        diagnostic: Arc::from("Catchup became eligible before the pruning-point boundary was sealed"),
    }
}

pub(super) fn notification_fault(fault: NotificationFault) -> ComponentFault {
    let kind = fault.kind();
    let disposition = match kind {
        FaultKind::SessionContinuityLost | FaultKind::NotificationInputInvalid(_) => FaultDisposition::Require(RecoveryMode::Resync),
        FaultKind::ScoreOutOfRange(_) => FaultDisposition::Fatal,
        FaultKind::Ownership(OwnershipFault::SessionDataEndpointLost) => FaultDisposition::Retry,
        _ => panic!("NotificationRouter reports only notification-source and endpoint faults"),
    };
    ComponentFault { source: Component::NodeService, disposition, kind, diagnostic: Arc::from(fault.diagnostic()) }
}

fn ownership_fault(kind: OwnershipFault, diagnostic: impl Into<Arc<str>>) -> ComponentFault {
    ComponentFault {
        source: Component::ProcessingSession,
        disposition: FaultDisposition::Fatal,
        kind: FaultKind::Ownership(kind),
        diagnostic: diagnostic.into(),
    }
}
