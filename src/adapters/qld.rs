use crate::adapters::{fppdirect, AdapterContext, AdapterError, AdapterOutput, FuelAdapter};
use crate::model::StateCode;

#[derive(Debug, Default, Clone, Copy)]
pub struct QldAdapter;

impl QldAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait::async_trait]
impl FuelAdapter for QldAdapter {
    fn id(&self) -> &'static str {
        "qld"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::QLD]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        fppdirect::fetch_fppdirect(ctx, self.id(), StateCode::QLD, &ctx.config.qld).await
    }
}
