import httpx


class HttpxCallbackSender:
    def __init__(self, *, timeout_seconds: float = 10.0) -> None:
        self.timeout = timeout_seconds

    async def post(self, url: str, body: bytes, headers: dict[str, str]) -> int:
        async with httpx.AsyncClient(
            timeout=self.timeout, follow_redirects=False
        ) as client:
            response = await client.post(url, content=body, headers=headers)
            return response.status_code
