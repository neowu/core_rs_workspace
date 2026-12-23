use framework_kafka::Topic;
use framework_kafka::producer::Producer;
use log_interface::EventMessage;

pub(crate) struct AppState {
    pub(crate) topics: Topics,
    pub(crate) producer: Producer,
}

pub(crate) struct Topics {
    pub(crate) event: Topic<EventMessage>,
}
