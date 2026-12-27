"""HTTP client shared by history imports and scheduled updates."""
from time import sleep

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def fetcher(session):
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods={"GET", "POST"})
    session.mount("https://", HTTPAdapter(max_retries=retry))

    def fetch(url, payload=None, *, tail=None):
        sleep(0.8)
        headers = {"Range": f"bytes=-{tail}", "Accept-Encoding": "identity"} if tail else {}
        response = session.request("POST" if payload else "GET", url, json=payload,
                                   headers=headers, timeout=(8, 50))
        response.raise_for_status()
        if tail and response.status_code == 206:
            # Drop the partial row at the beginning of a suffix range.
            start = response.content.lower().find(b"<tr>")
            if start < 0:
                raise ValueError("No complete table rows in partial response")
            return response.content[start:]
        return response.content

    return fetch
