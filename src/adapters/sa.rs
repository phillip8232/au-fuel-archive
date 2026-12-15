use crate::adapters::{fppdirect, AdapterContext, AdapterError, AdapterOutput, FuelAdapter};
use crate::model::StateCode;

#[derive(Debug, Default, Clone, Copy)]
pub struct SaAdapter;

impl SaAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait::async_trait]
impl FuelAdapter for SaAdapter {
    fn id(&self) -> &'static str {
        "sa"
    }

    fn states(&self) -> &'static [StateCode] {
        &[StateCode::SA]
    }

    async fn fetch(&self, ctx: &AdapterContext) -> Result<AdapterOutput, AdapterError> {
        fppdirect::fetch_fppdirect(ctx, self.id(), StateCode::SA, &ctx.config.sa).await
    }
}
