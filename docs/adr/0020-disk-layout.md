# ADR-0020: 학교 PC의 디스크 배치 — 데이터와 Docker를 모두 F:로

- 날짜: 2026-10-20 / 상태: 채택

## 상황
학교 PC의 C:는 232GB SSD인데 여유가 **3.8GB(99%)**까지 떨어져 **Docker Desktop이 시작조차 못 했다.**
전체 흐름 검증이 재생을 마친 직후 ClickHouse 조회에서 죽었다 (`Docker Desktop is unable to start`).

쌓인 것은 두 덩어리였다.
| 항목 | 크기 |
| --- | --- |
| `C:\DataBrain\data` (Parquet 등) | 4.4GB |
| WSL 디스크 이미지 `docker_data.vhdx` | 11.46GB |

**vhdx는 한 번 커지면 자동으로 줄지 않는다.** 토픽을 지우고 ClickHouse 볼륨을 날려도 파일 크기는 그대로다.
그래서 검증을 반복할수록 조금씩 커지고 언젠가 또 멈춘다. 학교 PC를 계속 쓸 예정이므로 한 번에 정리했다.

## 후보
| 방식 | 판정 |
| --- | --- |
| 빌드 캐시 정리 | **거의 효과 없음.** `docker system df`가 3.53GB '캐시 크기'로 보여 주지만 이미지가 참조해 회수 가능량은 12kB였다 (2026-10-19에 실제로 겪음) |
| `Optimize-VHD`로 vhdx 압축 | 효과는 있지만 **C:에 남는다.** 다시 커지면 같은 문제 |
| `data/`만 F:로 | 4.4GB 회수. 필요하지만 부족했다 (vhdx가 더 크다) |
| **`data/`와 WSL vhdx를 모두 F:로** | **채택.** 근본 해결 |

## 한 것
### 1단계 — `data/`를 F:로 옮기고 junction
```powershell
Move-Item C:\DataBrain\data F:\databrain-data
cmd /c mklink /J C:\DataBrain\data F:\databrain-data
```
**junction을 쓴 이유**: 경로가 `data/parquet/...`로 그대로 유지된다. `docker-compose.yml`의 `./data` 마운트,
`tools/`의 상대 경로, 집 PC와의 명령 호환성이 모두 그대로다. 심볼릭 링크와 달리 **관리자 권한도 필요 없다**.

### 2단계 — WSL vhdx를 F:로 (Docker Desktop GUI)
`Settings → Resources → Advanced → Disk image location`을 `F:\docker-desktop-data`로 바꾸고 `Apply & restart`.
Docker가 11.46GB를 통째로 옮기고 옛 위치를 지웠다. **이미지 5개 모두 보존**됐다.

## 결과
| | 전 | 후 |
| --- | --- | --- |
| C: 여유 | 3.8GB (99%) | **23GB (91%)** |
| WSL vhdx | `C:\...\AppData\Local\Docker\wsl` | `F:\docker-desktop-data\DockerDesktopWSL` |
| `data/` 실제 위치 | C: | `F:\databrain-data` (경로는 `data/` 그대로) |
| F: 여유 | 909GB | 893GB |

이전 뒤 전체 흐름 검증 1회 통과 (재생 236,050건, 창 방식 capacity 717.9, r² 0.951).
쓰레기 이미지 2개(`databrain-jobmanager/taskmanager`, ADR-0016 전 프로젝트 이름)도 지웠다.

## 하다가 막힌 것: GUI가 하는 일을 설정 파일로 흉내내면 안 된다
처음에 `settings-store.json`에 `"DataFolder": "F:\docker-desktop-data"`를 직접 넣고 재시작했다.
Docker Desktop은 **그 키를 유지했지만 데이터를 옮기지 않았다.** 엔진은 5초에 올라오고 이미지도 그대로였다.

실제 위치를 정하는 것은 Docker 설정이 아니라 **WSL 배포판 등록(레지스트리)**이었다.
```
HKCU:\...\Lxss\<guid>\BasePath = \?\C:\Users\...\AppData\Local\Docker\wsl\main
```
GUI의 '디스크 위치 변경'은 단순한 값 쓰기가 아니라 **배포판 등록 해제 → vhdx 이동 → 재등록**이라는 절차다.

그리고 이 잘못된 편집이 **GUI를 막았다.** 설정에는 F:가 적혀 있는데 실제는 C:에 있는 어긋난 상태였고,
GUI에서 같은 폴더를 고르니 '바뀐 게 없다'로 판단해 `Apply`가 아무 일도 하지 않았다.
키를 지우고 Docker를 재시작해 상태를 맞춘 뒤에야 GUI 변경이 동작했다.

> **규칙**: 설정 UI가 **절차**를 수행하는 항목(디스크 위치 이동, 마이그레이션 등)은 설정 파일을 고쳐
> 흉내내지 않는다. 값만 바꾸면 설정과 실제가 어긋나고, 그 어긋남이 정상 경로까지 막는다.

## 확인해 둔 것
- F:는 **NTFS 고정 디스크**다 (SATA HDD, ST1000DM010, 932GB). WSL2 vhdx를 둘 수 있다.
  exFAT·FAT32·이동식이면 안 된다
- F:는 HDD이고 C:는 SSD다. Docker 디스크를 HDD로 옮기면 느려질 수 있다 — **다만 이 프로젝트의
  병목은 Flink 처리(약 700건/초)이고 디스크가 아니므로 영향은 작을 것으로 추측한다.**
  이전 뒤 측정에서 capacity 717.9가 나와 이전 전(730, 687)과 범위가 겹친다 → 느려진 흔적은 없다

## 남은 일
- 이전 뒤 처리량을 3회 반복해 HDD 영향을 확인 (지금은 1회. 창 방식 capacity로 간접 확인했다)
- 집 PC에도 같은 배치가 필요한지는 그 PC 사정에 따른다 (이 ADR은 학교 PC 기록이다)
