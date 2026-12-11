// Dagster 학습 코스 슬라이드 공통 초기화
(function () {
  const footer = document.createElement("div");
  footer.className = "course-footer";
  footer.textContent = document.body.dataset.footer || "Dagster로 만드는 반도체 데이터 레이크하우스";
  document.body.appendChild(footer);

  mermaid.initialize({
    startOnLoad: false,
    theme: "neutral",
    fontFamily: '"Pretendard", "Noto Sans KR", "Malgun Gothic", sans-serif',
    themeVariables: { fontSize: "22px" },
    flowchart: { curve: "basis", htmlLabels: false, padding: 14 },
    securityLevel: "loose",
  });

  // 슬라이드 안의 그림은 숨어 있거나(display:none) 축소돼(transform: scale) 있어서
  // 그 자리에서 그리면 글자 폭을 잘못 잰다. mermaid.render()는 body에 임시 요소를 만들어
  // 원래 크기로 잰 뒤 SVG 문자열을 돌려주므로, 그걸 받아서 제자리에 넣는다.
  async function renderAllMermaid() {
    const nodes = document.querySelectorAll(".reveal .mermaid");
    let i = 0;
    for (const node of nodes) {
      const source = node.textContent;
      try {
        const { svg } = await mermaid.render(`mmd-${i++}`, source);
        node.innerHTML = svg;
        node.dataset.processed = "true";
      } catch (err) {
        console.error("mermaid", err);
      }
    }
  }

  renderAllMermaid()
    .finally(() =>
      Reveal.initialize({
        hash: true,
        slideNumber: "c/t",
        center: false,
        width: 1280,
        height: 720,
        margin: 0.06,
        transition: "fade",
        transitionSpeed: "fast",
        plugins: [RevealHighlight, RevealNotes, RevealZoom, RevealSearch],
      })
    );
})();
