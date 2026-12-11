"""1장에서 UI를 둘러볼 때 materialize해 보는 샘플 asset."""
import dagster as dg


@dg.asset(description="환영 인사를 돌려주는 가장 단순한 asset")
def hello_fab(context: dg.AssetExecutionContext) -> str:
    message = "안녕하세요, 가상 팹에 오신 걸 환영합니다!"
    context.log.info(message)
    return message
