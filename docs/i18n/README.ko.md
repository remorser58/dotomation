# Dotomation — 프로젝트 개요

[English](README.en.md) | [日本語](README.ja.md) | **한국어** | [简体中文](README.zh-CN.md)

이 문서는 프로젝트 개요이며 전체 번역이 아닙니다. 자세한 명령과 현재 동작은 연결된 주요 문서를 확인하세요.

Dotomation은 Dots 에이전트의 협업, 작업 맥락 보존, 증거에 따른 진행 상황 확인을 위한 Python 도구 모음입니다.

## 제공하는 기능

- Dots 중심 실행용 `dots-only`와 로컬 세션의 서브에이전트 지시용 `sub-dots` 두 운영 모드.
- `tools/dots.py`를 통한 직통 우편, 응답, 상태 보드, 세션 메모리와 체크포인트 작업 루프.
- `tools/subdots.py`의 역방향 MCP 브릿지 및 역할·확인 응답을 검사하는 모니터링·파일럿 도구.

## 시작하기

[메인 README](../../README.md)의 모드 비교부터 읽고 선택한 모드 안내로 이동하세요. 표준 라이브러리 도구에는 Python 3.9 이상이 필요합니다. 사용 권한이 있는 호스트와 에이전트 경로만 설정합니다.

## 지원 범위와 제약

- 도구 모음은 협업 도구와 계약을 제공하며 모델 계정이나 에이전트 실행 환경 자체를 제공하지 않습니다.
- 호스트·권한·쿼터·실동작 검증은 선택한 환경에 따라 다릅니다. 모니터링 기록만으로 작업 성공을 입증하지 않습니다.

## 자주 묻는 질문

### 어떤 모드를 선택하나요?

Dots 중심 실행은 `dots-only`, 기존 로컬 세션에서 Dots 서브에이전트를 지시하려면 `sub-dots`를 선택합니다. 설치와 쿼터 경로는 각 모드 문서를 확인하세요.

### 진행 기록이 있으면 완료인가요?

아닙니다. 진행 기록, 응답, 실제 검증은 서로 다른 증거입니다. 관련 결과물과 검증 기록을 읽고 완료를 판단합니다.

## 관련 문서

- [README](../../README.md)
- [Dots-only mode](../../modes/dots-only/README.md)
- [Sub-dots mode](../../modes/sub-dots/README.md)
- [Feature matrix](../../FEATURES.md)
- [Direct mail](../../workflows/direct-mail.md)
