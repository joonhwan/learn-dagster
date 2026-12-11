"""ex02: 문자열 다루기와 dict."""


def parse_header(lines: list[str]) -> dict[str, str]:
    """"# KEY=VALUE" 모양의 줄만 골라 {KEY: VALUE} dict로 만든다. 앞뒤 공백은 지운다.

    예: ["# TOOL=CDSEM-01", "# LOT = L1 ", "SITE,X_MM"] → {"TOOL": "CDSEM-01", "LOT": "L1"}
    힌트: line.startswith("# "), line[2:].split("=", 1), str.strip()
    """
    raise NotImplementedError("TODO")
