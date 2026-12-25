//! Share in-flight work or run a long-lived actor on the caller's executor.
mod call_feature;
#[cfg(feature = "qa")]
mod capture;
#[cfg(feature = "qa")]
pub use capture::{Recordable, RecordingError};
mod clock;
mod engine;
mod events;
mod host;
mod in_flight;
mod slot;
mod supervision;

use crate::{
    Admission, Batch, DispatchBatch, Effect, Feature, Hub, Input, SharedMetrics, Store, TaskId,
};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm, actor::ActorError,
};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

pub use call_feature::{CallFeature, CallStart, reduce_call};
pub use clock::{Clock, ManualClock, MonotonicClock, drive_debounce, drive_debounce_with_epoch};
pub use engine::{
    CloseHandle, CloseReport, Command, Decision, DriverFailure, DriverFault, Engine, EngineBuilder,
    Inbox, Observation, Publication, Published, RedactedPublication, Ticket, TryDispatchError,
};
pub use events::{Event, EventLog};
pub use host::{
    ClaimAuthority, ClaimError, ClaimToken, ClaimedTask, Disposition, HostWorkStatus, Pending,
    PendingEvent, PendingMeta, PendingRemoval, PendingSnapshot, PendingUpdate, Redacted, TaskRef,
    WorkClassification,
};
pub use in_flight::{
    CallChoice, CallError, CallFault, CallKind, CallScope, CallTicket, Calls, Completion,
    RevokedResources, Settlement,
};
pub use slot::{SingleSlot, SlotJob};
pub use supervision::{
    AdoptError, BarrierReport, Bridge, BridgeBuilder, BridgeCausalEvent, BridgeCausalOutcome,
    BridgeHandle, BridgeReport, CloseBarrier, CloseBarrierHandle, ClosingSession, GapPolicy,
    GroupChange, GroupClosed, ManagedSession, Route, RouteError, RouteTable, RoutedDelivery,
    SessionCloseOutcome, SessionGroup,
};

/// Only views are shared by readers. Live sessions do not require the feature,
/// its intents, private work or replies to be cloneable.
pub trait RuntimeFeature:
    SendOutsideWasm
    + 'static
    + Feature<
        ExpectedReply: SendOutsideWasm + 'static,
        Intent: SendOutsideWasm + 'static,
        Reply: SendOutsideWasm + 'static,
        Work: SendOutsideWasm + 'static,
        Fact: Clone + SendOutsideWasm + 'static,
        Metric: SendOutsideWasm + 'static,
        View: PartialEq + Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
    >
{
}

impl<S> RuntimeFeature for S
where
    S: Feature + SendOutsideWasm + 'static,
    S::ExpectedReply: SendOutsideWasm + 'static,
    S::Intent: SendOutsideWasm + 'static,
    S::Reply: SendOutsideWasm + 'static,
    S::Work: SendOutsideWasm + 'static,
    S::Fact: Clone + SendOutsideWasm + 'static,
    S::Metric: SendOutsideWasm + 'static,
    S::View: PartialEq + Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
{
}
