GrantFlow v5: 구현 명세와 검증 보고서

main.tex를 주 문서로 지정하고 XeLaTeX로 컴파일한다.
각 절은 sections 폴더에 있으며 개별 절을 주 문서로 컴파일하지 않는다.
ACL 스타일과 기존 본문 9.5 pt 설정을 유지한다. 그림은 TikZ 벡터이다.
PDF는 이 소스를 컴파일해 생성하며 Git 저장소에는 포함하지 않는다.
Stage 2/3 구현 명세이며 원본 Stage 1 제출 문서를 대체하지 않는다.
제출 코드는 protocol.py 한 파일이다.
검증 코드, workload, seed, 원본 결과와 전체 해시는 저장소의
runs/grantflow-requirements-redesign/compact 폴더에 보관한다.
이전 문서는 runs/grantflow-requirements-redesign/documentation-before에 보존한다.

2026-11-26 새 공식 slowdown 감사 부록을 sections/slowdown-audit-20261126.tex에 추가했다.
채택 코드는 기존 compact 그대로다. main.tex와 acl.sty의 글꼴·9.5pt 설정은 변경하지 않았다.
새 실험과 기존 기록을 부록에서 구분한다. 이전 PDF는 documentation-before에 보존하며, 새 소스는 Codex LaTeX preview에서 컴파일한다.

원 저장소 main.pdf는 이전 보고서이며 이번 부록을 반영하지 않는다. 수정 source는 데스크톱 LaTeX compiler에서 성공적으로 검증했다.
실험 아카이브: runs/grantflow-official-slowdown-20261126/ (REPORT.md, corpus/comparison.csv, documentation-before/).

2차 점수 개선 실험: runs/grantflow-score-improvement-02/REPORT.md.
기존 main.pdf는 이전 기록이며 새 소스의 부록은 Codex LaTeX preview로 확인한다.

2026-12-04 Stage 3: 확인된 grant 왕복과 현재 메시지의 누락·겹침 상태에 따른 조건부 허용량 확장.
Stage 2 기준본은 실험의 baseline/protocol.py에 보존한다.
검증 내역: runs/grantflow-stage3-20261204/REPORT.md. 기존 main.pdf는 새 부록을 반영하지 않는다.

Stage 3 채점 피드백 반영: runs/grantflow-stage3-feedback-20261204/REPORT.md.
최종 구현은 compact DATA/DONE의 관측 RTT와 발송 묶음 크기에 따라 pacing을 조정한다.
문서의 새 compact feedback 부록은 저장된 main.pdf에 반영하지 않았다. 소스를 Codex LaTeX preview에서 컴파일한다.
