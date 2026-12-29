"""Bounded diagnostics. Never send raw exception messages to the browser."""
import re

import requests
from lxml import etree

LABELS = {
    "robots_denied": "robots.txt 수집 금지",
    "rules_missing": "수집 규칙 미확인",
    "outside_origin": "다른 도메인으로 이동",
    "stopped": "매체 요청 중단",
    "timeout": "응답 시간 초과",
    "network": "네트워크 오류",
    "parse": "문서 분석 오류",
    "permission": "접근 제한",
    "unknown": "원인 미기록",
    "other": "기타 오류",
}
HTTP = {"403": "접근 거부", "404": "페이지 없음", "429": "호출 제한",
        "500": "서버 오류", "503": "서비스 불가"}


def code(exc):
    if isinstance(exc, requests.Timeout):
        return "timeout"
    if isinstance(exc, requests.RequestException):
        return "network"
    if isinstance(exc, PermissionError):
        return str(exc) if str(exc) in LABELS else "permission"
    if re.fullmatch(r"HTTP [1-5]\d\d", str(exc)):
        return str(exc)
    if isinstance(exc, (ValueError, etree.LxmlError, AttributeError, IndexError, TypeError)):
        return "parse"
    return "other"


def label(reason, status):
    if not reason:
        return "차단 · 원인 미기록" if status == "blocked" else "요청 오류 · 원인 미기록"
    prefix = "수집 규칙 조회 · " if reason.startswith("rules:") else ""
    reason = reason.removeprefix("rules:")
    if re.fullmatch(r"HTTP [1-5]\d\d", reason):
        return prefix + reason + " " + HTTP.get(reason[-3:], "응답 오류")
    if "timed out" in reason.lower():
        return prefix + LABELS["timeout"]
    if reason.startswith(("HTTPSConnectionPool(", "HTTPConnectionPool(", "('Connection aborted.")):
        return prefix + LABELS["network"]
    return prefix + LABELS.get(reason, "기타 오류")
