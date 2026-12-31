# Revisit admission, every arm (generated from revisit.csv by revisit_table.py)

GET is remote GET replayed from the arm's output. `local, turn 2` is `local_chunks` on requests whose session had exactly one earlier request on the instance. Shares are fractions. Native ρ columns are the native arm's samples (5 s apart, 60 s windows, every instance).


## qwen_traceA, GPU off, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 338,306 | 32,538 | 0 | 175,236 | 7,154 | 0.0000 | 0.9993 | 36.7535 |
| revisit-gate | 16,378 | 34,167 | 0 | 173,607 | 7,796 | 0.9506 | 0.9993 | 36.7535 |
| revisit-nogate | 46 | 30,129 | 0 | 177,645 | 6,564 | 1.0000 | 0.9993 | 36.7535 |
| revisit-fvw-gate | 127,206 | 34,657 | 0 | 173,117 | 7,636 | 0.9997 | 0.9993 | 36.7535 |
| revisit-fvw-nogate | 127,206 | 34,657 | 0 | 173,117 | 7,636 | 1.0000 | 0.9993 | 36.7535 |

## qwen_traceA, GPU off, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 335,924 | 34,920 | 0 | 172,854 | 7,604 | 0.0000 | 0.9979 | 18.2746 |
| revisit-gate | 25,013 | 39,353 | 0 | 168,421 | 8,835 | 0.9225 | 0.9979 | 18.2746 |
| revisit-nogate | 196 | 33,835 | 0 | 173,939 | 7,297 | 1.0000 | 0.9979 | 18.2746 |
| revisit-fvw-gate | 125,921 | 37,597 | 0 | 170,177 | 8,366 | 0.9990 | 0.9979 | 18.2746 |
| revisit-fvw-nogate | 125,921 | 37,597 | 0 | 170,177 | 8,366 | 1.0000 | 0.9979 | 18.2746 |

## qwen_traceA, GPU off, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 332,902 | 37,942 | 0 | 169,832 | 8,224 | 0.0000 | 0.9931 | 9.0352 |
| revisit-gate | 42,923 | 46,272 | 0 | 161,502 | 10,627 | 0.8697 | 0.9931 | 9.0352 |
| revisit-nogate | 1,040 | 39,074 | 0 | 168,700 | 8,051 | 1.0000 | 0.9931 | 9.0352 |
| revisit-fvw-gate | 125,274 | 41,799 | 0 | 165,975 | 10,390 | 0.9970 | 0.9931 | 9.0352 |
| revisit-fvw-nogate | 125,274 | 41,799 | 0 | 165,975 | 10,390 | 1.0000 | 0.9931 | 9.0352 |

## qwen_traceA, GPU off, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 322,340 | 48,504 | 0 | 159,270 | 11,090 | 0.0000 | 0.8833 | 3.5429 |
| revisit-gate | 96,490 | 62,423 | 0 | 145,351 | 14,184 | 0.6856 | 0.8833 | 3.5429 |
| revisit-nogate | 7,508 | 50,823 | 0 | 156,951 | 8,160 | 1.0000 | 0.8833 | 3.5429 |
| revisit-fvw-gate | 153,930 | 57,644 | 0 | 150,130 | 17,763 | 0.8182 | 0.8833 | 3.5429 |
| revisit-fvw-nogate | 128,737 | 60,281 | 0 | 147,493 | 20,783 | 1.0000 | 0.8833 | 3.5429 |

## qwen_traceA, GPU off, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 297,111 | 73,733 | 0 | 134,041 | 19,705 | 0.0000 | 0.3299 | 1.7141 |
| revisit-gate | 207,318 | 82,619 | 0 | 125,155 | 20,525 | 0.2669 | 0.3299 | 1.7141 |
| revisit-nogate | 25,458 | 70,604 | 0 | 137,170 | 8,182 | 1.0000 | 0.3299 | 1.7141 |
| revisit-fvw-gate | 232,861 | 80,851 | 0 | 126,923 | 22,371 | 0.2841 | 0.3299 | 1.7141 |
| revisit-fvw-nogate | 138,958 | 88,741 | 0 | 119,033 | 32,553 | 1.0000 | 0.3299 | 1.7141 |

## qwen_traceA, GPU off, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 336,907 | 33,937 | 0 | 173,837 | 7,687 | 0.0000 | 0.9922 | 12.5915 |
| revisit-gate | 44,410 | 40,283 | 0 | 167,491 | 9,232 | 0.8648 | 0.9922 | 12.5915 |
| revisit-nogate | 1,727 | 37,212 | 0 | 170,562 | 7,520 | 1.0000 | 0.9922 | 12.5915 |
| revisit-fvw-gate | 129,031 | 37,615 | 0 | 170,159 | 9,845 | 0.9945 | 0.9922 | 12.5915 |
| revisit-fvw-nogate | 128,752 | 37,657 | 0 | 170,117 | 9,873 | 1.0000 | 0.9922 | 12.5915 |

## qwen_traceA, GPU off, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 330,106 | 40,738 | 0 | 167,036 | 9,478 | 0.0000 | 0.9333 | 6.2465 |
| revisit-gate | 80,464 | 52,055 | 0 | 155,719 | 12,403 | 0.7466 | 0.9333 | 6.2465 |
| revisit-nogate | 5,806 | 46,756 | 0 | 161,018 | 8,022 | 1.0000 | 0.9333 | 6.2465 |
| revisit-fvw-gate | 140,264 | 48,321 | 0 | 159,453 | 15,342 | 0.9221 | 0.9333 | 6.2465 |
| revisit-fvw-nogate | 130,430 | 49,217 | 0 | 158,557 | 16,202 | 1.0000 | 0.9333 | 6.2465 |

## qwen_traceA, GPU off, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 311,448 | 59,396 | 0 | 148,378 | 15,600 | 0.0000 | 0.5941 | 3.0757 |
| revisit-gate | 153,181 | 71,134 | 0 | 136,640 | 17,749 | 0.4835 | 0.5941 | 3.0757 |
| revisit-nogate | 18,938 | 63,232 | 0 | 144,542 | 8,078 | 1.0000 | 0.5941 | 3.0757 |
| revisit-fvw-gate | 198,451 | 67,152 | 0 | 140,622 | 20,789 | 0.5392 | 0.5941 | 3.0757 |
| revisit-fvw-nogate | 137,807 | 73,783 | 0 | 133,991 | 27,439 | 1.0000 | 0.5941 | 3.0757 |

## qwen_traceA, GPU off, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 255,145 | 115,699 | 0 | 92,075 | 33,781 | 0.0000 | 0.0014 | 1.1406 |
| revisit-gate | 253,869 | 116,001 | 0 | 91,773 | 33,861 | 0.0027 | 0.0014 | 1.1406 |
| revisit-nogate | 51,261 | 96,838 | 0 | 110,936 | 8,105 | 1.0000 | 0.0014 | 1.1406 |
| revisit-fvw-gate | 254,152 | 116,016 | 0 | 91,758 | 33,897 | 0.0027 | 0.0014 | 1.1406 |
| revisit-fvw-nogate | 154,963 | 118,393 | 0 | 89,381 | 40,066 | 1.0000 | 0.0014 | 1.1406 |

## qwen_traceA, GPU off, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-gate | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-nogate | 71,131 | 121,699 | 0 | 86,075 | 8,126 | 1.0000 | 0.0000 | 0.3956 |
| revisit-fvw-gate | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-fvw-nogate | 164,240 | 152,093 | 0 | 55,681 | 47,210 | 1.0000 | 0.0000 | 0.3956 |

## qwen_traceA, GPU h100, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 320,944 | 1,116 | 48,784 | 157,874 | 190 | 0.0000 | 0.9993 | 35.4577 |
| revisit-gate | 15,159 | 31,205 | 20,116 | 156,453 | 7,391 | 0.9488 | 0.9993 | 35.4577 |
| revisit-nogate | 16 | 2 | 49,895 | 157,877 | 0 | 1.0000 | 0.9993 | 35.4577 |
| revisit-fvw-gate | 124,205 | 2,167 | 47,733 | 157,874 | 523 | 0.9997 | 0.9993 | 35.4577 |
| revisit-fvw-nogate | 124,205 | 2,167 | 47,733 | 157,874 | 523 | 1.0000 | 0.9993 | 35.4577 |

## qwen_traceA, GPU h100, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 320,944 | 28,261 | 21,639 | 157,874 | 6,440 | 0.0000 | 0.9979 | 17.7289 |
| revisit-gate | 24,727 | 34,197 | 19,217 | 154,360 | 8,051 | 0.9196 | 0.9979 | 17.7289 |
| revisit-nogate | 76 | 31 | 49,883 | 157,860 | 0 | 1.0000 | 0.9979 | 17.7289 |
| revisit-fvw-gate | 124,265 | 30,945 | 18,955 | 157,874 | 7,273 | 0.9990 | 0.9979 | 17.7289 |
| revisit-fvw-nogate | 124,265 | 30,945 | 18,955 | 157,874 | 7,273 | 1.0000 | 0.9979 | 17.7289 |

## qwen_traceA, GPU h100, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 320,944 | 31,316 | 18,584 | 157,874 | 7,216 | 0.0000 | 0.9931 | 8.8644 |
| revisit-gate | 42,816 | 39,493 | 17,506 | 150,775 | 9,982 | 0.8611 | 0.9931 | 8.8644 |
| revisit-nogate | 456 | 110 | 49,861 | 157,803 | 10 | 1.0000 | 0.9931 | 8.8644 |
| revisit-fvw-gate | 124,560 | 35,419 | 15,084 | 157,271 | 9,252 | 0.9970 | 0.9931 | 8.8644 |
| revisit-fvw-nogate | 124,560 | 35,419 | 15,084 | 157,271 | 9,252 | 1.0000 | 0.9931 | 8.8644 |

## qwen_traceA, GPU h100, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 320,943 | 44,330 | 5,571 | 157,873 | 10,319 | 0.0000 | 0.8792 | 3.5408 |
| revisit-gate | 97,589 | 61,179 | 6,547 | 140,048 | 14,198 | 0.6723 | 0.8792 | 3.5408 |
| revisit-nogate | 3,425 | 3,394 | 49,100 | 155,280 | 27 | 1.0000 | 0.8792 | 3.5408 |
| revisit-fvw-gate | 152,439 | 56,245 | 4,351 | 147,178 | 17,939 | 0.8133 | 0.8792 | 3.5408 |
| revisit-fvw-nogate | 126,631 | 58,774 | 5,069 | 143,931 | 21,103 | 1.0000 | 0.8792 | 3.5408 |

## qwen_traceA, GPU h100, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 297,111 | 73,733 | 0 | 134,041 | 19,705 | 0.0000 | 0.3299 | 1.7141 |
| revisit-gate | 206,536 | 82,183 | 1,326 | 124,265 | 20,670 | 0.2667 | 0.3299 | 1.7141 |
| revisit-nogate | 21,208 | 16,561 | 47,391 | 143,822 | 149 | 1.0000 | 0.3299 | 1.7141 |
| revisit-fvw-gate | 232,547 | 80,170 | 886 | 126,718 | 22,360 | 0.2818 | 0.3299 | 1.7141 |
| revisit-fvw-nogate | 137,383 | 87,467 | 2,815 | 117,492 | 32,768 | 1.0000 | 0.3299 | 1.7141 |

## qwen_traceA, GPU h100, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 250,598 | 10,287 | 109,959 | 87,528 | 2,815 | 0.0000 | 0.9826 | 11.4225 |
| revisit-gate | 41,027 | 32,732 | 87,722 | 87,320 | 9,217 | 0.8238 | 0.9826 | 11.4225 |
| revisit-nogate | 625 | 131 | 120,155 | 87,488 | 0 | 1.0000 | 0.9826 | 11.4225 |
| revisit-fvw-gate | 125,153 | 12,480 | 107,766 | 87,528 | 4,261 | 0.9915 | 0.9826 | 11.4225 |
| revisit-fvw-nogate | 124,978 | 12,496 | 107,750 | 87,528 | 4,262 | 1.0000 | 0.9826 | 11.4225 |

## qwen_traceA, GPU h100, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 250,598 | 35,799 | 84,447 | 87,528 | 10,078 | 0.0000 | 0.8411 | 5.7113 |
| revisit-gate | 77,423 | 42,079 | 78,560 | 87,135 | 12,863 | 0.6838 | 0.8411 | 5.7113 |
| revisit-nogate | 2,143 | 836 | 119,565 | 87,373 | 0 | 1.0000 | 0.8411 | 5.7113 |
| revisit-fvw-gate | 136,084 | 41,318 | 78,939 | 87,517 | 14,999 | 0.8724 | 0.8411 | 5.7113 |
| revisit-fvw-nogate | 126,496 | 42,236 | 78,021 | 87,517 | 15,892 | 1.0000 | 0.8411 | 5.7113 |

## qwen_traceA, GPU h100, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 250,598 | 53,518 | 66,728 | 87,528 | 17,662 | 0.0000 | 0.3898 | 2.8556 |
| revisit-gate | 151,770 | 59,139 | 61,736 | 86,899 | 18,942 | 0.3660 | 0.3898 | 2.8556 |
| revisit-nogate | 6,922 | 2,525 | 118,399 | 86,850 | 0 | 1.0000 | 0.3898 | 2.8556 |
| revisit-fvw-gate | 185,296 | 58,356 | 62,080 | 87,338 | 21,311 | 0.4173 | 0.3898 | 2.8556 |
| revisit-fvw-nogate | 131,265 | 64,628 | 56,190 | 86,956 | 27,757 | 1.0000 | 0.3898 | 2.8556 |

## qwen_traceA, GPU h100, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 250,270 | 113,869 | 6,696 | 87,209 | 34,147 | 0.0000 | 0.0010 | 1.1406 |
| revisit-gate | 249,037 | 114,074 | 6,760 | 86,940 | 34,188 | 0.0027 | 0.0010 | 1.1406 |
| revisit-nogate | 21,930 | 12,105 | 113,337 | 82,332 | 18 | 1.0000 | 0.0010 | 1.1406 |
| revisit-fvw-gate | 249,367 | 114,061 | 6,731 | 86,982 | 34,224 | 0.0027 | 0.0010 | 1.1406 |
| revisit-fvw-nogate | 145,315 | 111,234 | 22,528 | 74,012 | 40,994 | 1.0000 | 0.0010 | 1.1406 |

## qwen_traceA, GPU h100, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-gate | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-nogate | 44,668 | 27,453 | 107,342 | 72,979 | 36 | 1.0000 | 0.0000 | 0.3956 |
| revisit-fvw-gate | 213,493 | 157,351 | 0 | 50,423 | 44,994 | 0.0000 | 0.0000 | 0.3956 |
| revisit-fvw-nogate | 158,857 | 146,717 | 11,097 | 49,960 | 47,794 | 1.0000 | 0.0000 | 0.3956 |

## qwen_thinking, GPU off, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 157,049 | 38,919 | 0 | 50,047 | 346 | 0.0000 | 0.9993 | 23.9859 |
| revisit-gate | 13,994 | 38,683 | 0 | 50,283 | 303 | 0.9187 | 0.9993 | 23.9859 |
| revisit-nogate | 1,323 | 3,676 | 0 | 85,290 | 59 | 1.0000 | 0.9993 | 23.9859 |
| revisit-fvw-gate | 119,851 | 40,680 | 0 | 48,286 | 631 | 0.9969 | 0.9993 | 23.9859 |
| revisit-fvw-nogate | 119,851 | 40,680 | 0 | 48,286 | 631 | 1.0000 | 0.9993 | 23.9859 |

## qwen_thinking, GPU off, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 145,634 | 50,334 | 0 | 38,632 | 1,212 | 0.0000 | 0.9951 | 10.9014 |
| revisit-gate | 22,880 | 49,117 | 0 | 39,849 | 1,120 | 0.8578 | 0.9951 | 10.9014 |
| revisit-nogate | 3,780 | 7,312 | 0 | 81,654 | 291 | 1.0000 | 0.9951 | 10.9014 |
| revisit-fvw-gate | 115,392 | 50,563 | 0 | 38,403 | 1,685 | 0.9941 | 0.9951 | 10.9014 |
| revisit-fvw-nogate | 115,357 | 50,562 | 0 | 38,404 | 1,685 | 1.0000 | 0.9951 | 10.9014 |

## qwen_thinking, GPU off, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 133,965 | 62,003 | 0 | 26,963 | 2,906 | 0.0000 | 0.8110 | 5.2148 |
| revisit-gate | 40,865 | 60,110 | 0 | 28,856 | 1,889 | 0.7261 | 0.8110 | 5.2148 |
| revisit-nogate | 6,384 | 13,560 | 0 | 75,406 | 497 | 1.0000 | 0.8110 | 5.2148 |
| revisit-fvw-gate | 114,228 | 59,614 | 0 | 29,352 | 3,248 | 0.9452 | 0.8110 | 5.2148 |
| revisit-fvw-nogate | 113,551 | 59,580 | 0 | 29,386 | 3,248 | 1.0000 | 0.8110 | 5.2148 |

## qwen_thinking, GPU off, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 122,825 | 73,143 | 0 | 15,823 | 5,147 | 0.0000 | 0.2724 | 2.0028 |
| revisit-gate | 85,109 | 72,239 | 0 | 16,727 | 4,400 | 0.2893 | 0.2724 | 2.0028 |
| revisit-nogate | 9,347 | 19,789 | 0 | 69,177 | 911 | 1.0000 | 0.2724 | 2.0028 |
| revisit-fvw-gate | 116,760 | 72,219 | 0 | 16,747 | 5,284 | 0.4303 | 0.2724 | 2.0028 |
| revisit-fvw-nogate | 112,273 | 70,411 | 0 | 18,555 | 5,262 | 1.0000 | 0.2724 | 2.0028 |

## qwen_thinking, GPU off, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-gate | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-nogate | 10,926 | 22,918 | 0 | 66,048 | 1,061 | 1.0000 | 0.0000 | 0.9898 |
| revisit-fvw-gate | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-fvw-nogate | 110,436 | 77,037 | 0 | 11,929 | 5,862 | 1.0000 | 0.0000 | 0.9898 |

## qwen_thinking, GPU off, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 147,635 | 48,333 | 0 | 40,633 | 1,800 | 0.0000 | 0.7693 | 8.2113 |
| revisit-gate | 43,492 | 43,248 | 0 | 45,718 | 1,292 | 0.7303 | 0.7693 | 8.2113 |
| revisit-nogate | 6,827 | 11,490 | 0 | 77,476 | 189 | 1.0000 | 0.7693 | 8.2113 |
| revisit-fvw-gate | 125,763 | 47,728 | 0 | 41,238 | 2,483 | 0.9237 | 0.7693 | 8.2113 |
| revisit-fvw-nogate | 124,558 | 47,894 | 0 | 41,072 | 2,589 | 1.0000 | 0.7693 | 8.2113 |

## qwen_thinking, GPU off, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 133,498 | 62,470 | 0 | 26,496 | 4,185 | 0.0000 | 0.3998 | 3.6831 |
| revisit-gate | 70,916 | 58,307 | 0 | 30,659 | 2,857 | 0.4730 | 0.3998 | 3.6831 |
| revisit-nogate | 9,223 | 16,657 | 0 | 72,309 | 407 | 1.0000 | 0.3998 | 3.6831 |
| revisit-fvw-gate | 122,867 | 60,689 | 0 | 28,277 | 4,344 | 0.6672 | 0.3998 | 3.6831 |
| revisit-fvw-nogate | 119,976 | 59,574 | 0 | 29,392 | 4,362 | 1.0000 | 0.3998 | 3.6831 |

## qwen_thinking, GPU off, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 124,436 | 71,532 | 0 | 17,434 | 5,472 | 0.0000 | 0.0645 | 1.7535 |
| revisit-gate | 105,776 | 70,635 | 0 | 18,331 | 5,127 | 0.1257 | 0.0645 | 1.7535 |
| revisit-nogate | 11,097 | 20,133 | 0 | 68,833 | 461 | 1.0000 | 0.0645 | 1.7535 |
| revisit-fvw-gate | 122,185 | 71,240 | 0 | 17,726 | 5,463 | 0.1740 | 0.0645 | 1.7535 |
| revisit-fvw-nogate | 116,974 | 69,567 | 0 | 19,399 | 5,514 | 1.0000 | 0.0645 | 1.7535 |

## qwen_thinking, GPU off, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 119,016 | 76,952 | 0 | 12,014 | 6,190 | 0.0000 | 0.0000 | 0.6688 |
| revisit-gate | 119,016 | 76,952 | 0 | 12,014 | 6,190 | 0.0000 | 0.0000 | 0.6688 |
| revisit-nogate | 12,619 | 22,310 | 0 | 66,656 | 618 | 1.0000 | 0.0000 | 0.6688 |
| revisit-fvw-gate | 119,016 | 76,952 | 0 | 12,014 | 6,190 | 0.0000 | 0.0000 | 0.6688 |
| revisit-fvw-nogate | 114,622 | 75,805 | 0 | 13,161 | 6,185 | 1.0000 | 0.0000 | 0.6688 |

## qwen_thinking, GPU off, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-gate | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-nogate | 14,257 | 23,502 | 0 | 65,464 | 630 | 1.0000 | 0.0000 | 0.3235 |
| revisit-fvw-gate | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-fvw-nogate | 114,588 | 79,014 | 0 | 9,952 | 6,577 | 1.0000 | 0.0000 | 0.3235 |

## qwen_thinking, GPU h100, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 121,744 | 1,602 | 72,622 | 14,742 | 269 | 0.0000 | 0.9993 | 20.0000 |
| revisit-gate | 12,804 | 2,502 | 71,766 | 14,698 | 239 | 0.8925 | 0.9993 | 20.0000 |
| revisit-nogate | 210 | 0 | 74,224 | 14,742 | 0 | 1.0000 | 0.9993 | 20.0000 |
| revisit-fvw-gate | 105,579 | 1,911 | 72,313 | 14,742 | 541 | 0.9969 | 0.9993 | 20.0000 |
| revisit-fvw-nogate | 105,579 | 1,911 | 72,313 | 14,742 | 541 | 1.0000 | 0.9993 | 20.0000 |

## qwen_thinking, GPU h100, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 121,744 | 6,903 | 67,321 | 14,742 | 1,215 | 0.0000 | 0.9785 | 10.0000 |
| revisit-gate | 21,455 | 14,742 | 59,581 | 14,643 | 1,028 | 0.8276 | 0.9785 | 10.0000 |
| revisit-nogate | 734 | 0 | 74,224 | 14,742 | 0 | 1.0000 | 0.9785 | 10.0000 |
| revisit-fvw-gate | 106,139 | 7,678 | 66,546 | 14,742 | 1,564 | 0.9941 | 0.9785 | 10.0000 |
| revisit-fvw-nogate | 106,103 | 7,677 | 66,547 | 14,742 | 1,564 | 1.0000 | 0.9785 | 10.0000 |

## qwen_thinking, GPU h100, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 121,744 | 21,402 | 52,822 | 14,742 | 2,793 | 0.0000 | 0.7596 | 5.0000 |
| revisit-gate | 38,686 | 39,431 | 35,230 | 14,305 | 2,018 | 0.6767 | 0.7596 | 5.0000 |
| revisit-nogate | 1,502 | 0 | 74,224 | 14,742 | 0 | 1.0000 | 0.7596 | 5.0000 |
| revisit-fvw-gate | 107,804 | 19,506 | 54,723 | 14,737 | 2,953 | 0.9245 | 0.7596 | 5.0000 |
| revisit-fvw-nogate | 106,870 | 19,612 | 54,617 | 14,737 | 3,108 | 1.0000 | 0.7596 | 5.0000 |

## qwen_thinking, GPU h100, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 121,717 | 71,231 | 3,020 | 14,715 | 5,144 | 0.0000 | 0.2689 | 1.9972 |
| revisit-gate | 84,776 | 62,255 | 13,514 | 13,197 | 4,543 | 0.2573 | 0.2689 | 1.9972 |
| revisit-nogate | 3,448 | 1,309 | 72,989 | 14,668 | 36 | 1.0000 | 0.2689 | 1.9972 |
| revisit-fvw-gate | 115,455 | 68,487 | 5,983 | 14,496 | 5,227 | 0.4189 | 0.2689 | 1.9972 |
| revisit-fvw-nogate | 108,804 | 66,184 | 8,408 | 14,374 | 5,141 | 1.0000 | 0.2689 | 1.9972 |

## qwen_thinking, GPU h100, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-gate | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-nogate | 5,937 | 4,603 | 71,066 | 13,297 | 215 | 1.0000 | 0.0000 | 0.9898 |
| revisit-fvw-gate | 116,770 | 79,198 | 0 | 9,768 | 5,863 | 0.0000 | 0.0000 | 0.9898 |
| revisit-fvw-nogate | 108,686 | 73,926 | 4,591 | 10,449 | 5,852 | 1.0000 | 0.0000 | 0.9898 |

## qwen_thinking, GPU h100, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 118,558 | 7,292 | 70,118 | 11,556 | 2,183 | 0.0000 | 0.6791 | 6.6972 |
| revisit-gate | 39,192 | 14,307 | 63,103 | 11,556 | 1,690 | 0.6576 | 0.6791 | 6.6972 |
| revisit-nogate | 1,592 | 0 | 77,410 | 11,556 | 0 | 1.0000 | 0.6791 | 6.6972 |
| revisit-fvw-gate | 109,263 | 9,137 | 68,273 | 11,556 | 2,509 | 0.8893 | 0.6791 | 6.6972 |
| revisit-fvw-nogate | 108,625 | 9,231 | 68,179 | 11,556 | 2,543 | 1.0000 | 0.6791 | 6.6972 |

## qwen_thinking, GPU h100, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 118,558 | 29,118 | 48,292 | 11,556 | 3,823 | 0.0000 | 0.3410 | 3.3486 |
| revisit-gate | 66,072 | 33,741 | 43,669 | 11,556 | 3,024 | 0.4237 | 0.3410 | 3.3486 |
| revisit-nogate | 2,528 | 50 | 77,360 | 11,556 | 0 | 1.0000 | 0.3410 | 3.3486 |
| revisit-fvw-gate | 112,315 | 28,727 | 48,683 | 11,556 | 3,946 | 0.6127 | 0.3410 | 3.3486 |
| revisit-fvw-nogate | 109,561 | 28,544 | 48,866 | 11,556 | 3,948 | 1.0000 | 0.3410 | 3.3486 |

## qwen_thinking, GPU h100, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 118,558 | 50,412 | 26,998 | 11,556 | 4,930 | 0.0000 | 0.0511 | 1.6743 |
| revisit-gate | 102,567 | 49,222 | 28,188 | 11,556 | 4,676 | 0.1073 | 0.0511 | 1.6743 |
| revisit-nogate | 4,303 | 98 | 77,323 | 11,545 | 0 | 1.0000 | 0.0511 | 1.6743 |
| revisit-fvw-gate | 116,792 | 51,057 | 26,353 | 11,556 | 4,926 | 0.1497 | 0.0511 | 1.6743 |
| revisit-fvw-nogate | 111,336 | 57,529 | 19,881 | 11,556 | 4,978 | 1.0000 | 0.0511 | 1.6743 |

## qwen_thinking, GPU h100, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 118,558 | 74,788 | 2,622 | 11,556 | 6,130 | 0.0000 | 0.0000 | 0.6688 |
| revisit-gate | 118,558 | 74,788 | 2,622 | 11,556 | 6,130 | 0.0000 | 0.0000 | 0.6688 |
| revisit-nogate | 6,311 | 219 | 77,244 | 11,503 | 0 | 1.0000 | 0.0000 | 0.6688 |
| revisit-fvw-gate | 118,558 | 74,788 | 2,622 | 11,556 | 6,130 | 0.0000 | 0.0000 | 0.6688 |
| revisit-fvw-nogate | 113,357 | 72,609 | 4,810 | 11,547 | 6,133 | 1.0000 | 0.0000 | 0.6688 |

## qwen_thinking, GPU h100, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-gate | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-nogate | 8,420 | 1,604 | 76,511 | 10,851 | 42 | 1.0000 | 0.0000 | 0.3235 |
| revisit-fvw-gate | 116,182 | 79,786 | 0 | 9,180 | 6,572 | 0.0000 | 0.0000 | 0.3235 |
| revisit-fvw-nogate | 114,260 | 78,244 | 1,085 | 9,637 | 6,569 | 1.0000 | 0.0000 | 0.3235 |

## qwen_coder, GPU off, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 876,748 | 68,042 | 0 | 556,676 | 282 | 0.0000 | 0.9993 | 70.1831 |
| revisit-gate | 38,990 | 93,626 | 0 | 531,092 | 944 | 0.9585 | 0.9993 | 70.1831 |
| revisit-nogate | 2,384 | 39,809 | 0 | 584,909 | 1,739 | 1.0000 | 0.9993 | 70.1831 |
| revisit-fvw-gate | 467,187 | 114,231 | 0 | 510,487 | 604 | 0.9995 | 0.9993 | 70.1831 |
| revisit-fvw-nogate | 467,187 | 114,231 | 0 | 510,487 | 604 | 1.0000 | 0.9993 | 70.1831 |

## qwen_coder, GPU off, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 788,254 | 156,536 | 0 | 468,182 | 1,298 | 0.0000 | 0.9986 | 31.8134 |
| revisit-gate | 40,706 | 151,225 | 0 | 473,493 | 1,751 | 0.9567 | 0.9986 | 31.8134 |
| revisit-nogate | 6,241 | 69,503 | 0 | 555,215 | 2,241 | 1.0000 | 0.9986 | 31.8134 |
| revisit-fvw-gate | 395,116 | 217,466 | 0 | 407,252 | 4,297 | 0.9989 | 0.9986 | 31.8134 |
| revisit-fvw-nogate | 395,107 | 217,466 | 0 | 407,252 | 4,297 | 1.0000 | 0.9986 | 31.8134 |

## qwen_coder, GPU off, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 683,808 | 260,982 | 0 | 363,736 | 6,253 | 0.0000 | 0.9979 | 13.7077 |
| revisit-gate | 54,684 | 208,409 | 0 | 416,309 | 3,024 | 0.9388 | 0.9979 | 13.7077 |
| revisit-nogate | 11,188 | 84,682 | 0 | 540,036 | 2,760 | 1.0000 | 0.9979 | 13.7077 |
| revisit-fvw-gate | 345,863 | 293,822 | 0 | 330,896 | 10,632 | 0.9984 | 0.9979 | 13.7077 |
| revisit-fvw-nogate | 345,863 | 293,822 | 0 | 330,896 | 10,632 | 1.0000 | 0.9979 | 13.7077 |

## qwen_coder, GPU off, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 612,340 | 332,450 | 0 | 292,268 | 13,673 | 0.0000 | 0.9965 | 4.8523 |
| revisit-gate | 108,909 | 278,703 | 0 | 346,015 | 5,637 | 0.8499 | 0.9965 | 4.8523 |
| revisit-nogate | 16,519 | 98,995 | 0 | 525,723 | 3,535 | 1.0000 | 0.9965 | 4.8523 |
| revisit-fvw-gate | 313,495 | 348,621 | 0 | 276,097 | 15,983 | 0.9974 | 0.9965 | 4.8523 |
| revisit-fvw-nogate | 313,495 | 348,621 | 0 | 276,097 | 15,983 | 1.0000 | 0.9965 | 4.8523 |

## qwen_coder, GPU off, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 574,395 | 370,395 | 0 | 254,323 | 17,342 | 0.0000 | 0.9903 | 2.3087 |
| revisit-gate | 195,970 | 336,595 | 0 | 288,123 | 10,935 | 0.6832 | 0.9903 | 2.3087 |
| revisit-nogate | 21,075 | 112,602 | 0 | 512,116 | 4,632 | 1.0000 | 0.9903 | 2.3087 |
| revisit-fvw-gate | 330,682 | 379,581 | 0 | 245,137 | 21,928 | 0.8884 | 0.9903 | 2.3087 |
| revisit-fvw-nogate | 300,447 | 380,927 | 0 | 243,791 | 22,927 | 1.0000 | 0.9903 | 2.3087 |

## qwen_coder, GPU off, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 821,228 | 123,562 | 0 | 501,156 | 4,654 | 0.0000 | 0.9983 | 21.2958 |
| revisit-gate | 62,024 | 115,059 | 0 | 509,659 | 1,362 | 0.9398 | 0.9983 | 21.2958 |
| revisit-nogate | 12,920 | 70,213 | 0 | 554,505 | 1,492 | 1.0000 | 0.9983 | 21.2958 |
| revisit-fvw-gate | 473,973 | 161,157 | 0 | 463,561 | 7,413 | 0.9987 | 0.9983 | 21.2958 |
| revisit-fvw-nogate | 473,973 | 161,157 | 0 | 463,561 | 7,413 | 1.0000 | 0.9983 | 21.2958 |

## qwen_coder, GPU off, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 736,990 | 207,800 | 0 | 416,918 | 10,365 | 0.0000 | 0.9976 | 9.4613 |
| revisit-gate | 96,805 | 184,913 | 0 | 439,805 | 3,059 | 0.8887 | 0.9976 | 9.4613 |
| revisit-nogate | 16,854 | 83,103 | 0 | 541,615 | 1,873 | 1.0000 | 0.9976 | 9.4613 |
| revisit-fvw-gate | 415,288 | 238,716 | 0 | 386,002 | 13,042 | 0.9982 | 0.9976 | 9.4613 |
| revisit-fvw-nogate | 415,288 | 238,716 | 0 | 386,002 | 13,042 | 1.0000 | 0.9976 | 9.4613 |

## qwen_coder, GPU off, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 675,035 | 269,755 | 0 | 354,963 | 14,592 | 0.0000 | 0.9951 | 4.4419 |
| revisit-gate | 165,500 | 246,437 | 0 | 378,281 | 7,326 | 0.7787 | 0.9951 | 4.4419 |
| revisit-nogate | 21,179 | 95,968 | 0 | 528,750 | 2,480 | 1.0000 | 0.9951 | 4.4419 |
| revisit-fvw-gate | 376,330 | 292,796 | 0 | 331,922 | 17,297 | 0.9952 | 0.9951 | 4.4419 |
| revisit-fvw-nogate | 376,051 | 292,844 | 0 | 331,874 | 17,300 | 1.0000 | 0.9951 | 4.4419 |

## qwen_coder, GPU off, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 591,516 | 353,274 | 0 | 271,444 | 23,036 | 0.0000 | 0.2328 | 1.5633 |
| revisit-gate | 436,769 | 348,748 | 0 | 275,970 | 20,286 | 0.2685 | 0.2328 | 1.5633 |
| revisit-nogate | 38,942 | 123,829 | 0 | 500,889 | 2,974 | 1.0000 | 0.2328 | 1.5633 |
| revisit-fvw-gate | 511,419 | 357,587 | 0 | 267,131 | 24,608 | 0.2981 | 0.2328 | 1.5633 |
| revisit-fvw-nogate | 353,536 | 360,961 | 0 | 263,757 | 29,911 | 1.0000 | 0.2328 | 1.5633 |

## qwen_coder, GPU off, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-gate | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-nogate | 66,922 | 156,735 | 0 | 467,983 | 3,212 | 1.0000 | 0.0000 | 0.6695 |
| revisit-fvw-gate | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-fvw-nogate | 358,052 | 417,268 | 0 | 207,450 | 42,796 | 1.0000 | 0.0000 | 0.6695 |

## qwen_coder, GPU h100, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 607,885 | 1,323 | 335,582 | 287,813 | 171 | 0.0000 | 0.9993 | 47.5352 |
| revisit-gate | 26,292 | 3,648 | 334,773 | 286,297 | 479 | 0.9566 | 0.9993 | 47.5352 |
| revisit-nogate | 215 | 0 | 336,905 | 287,813 | 0 | 1.0000 | 0.9993 | 47.5352 |
| revisit-fvw-gate | 317,748 | 5,255 | 331,651 | 287,812 | 705 | 0.9995 | 0.9993 | 47.5352 |
| revisit-fvw-nogate | 317,748 | 5,255 | 331,651 | 287,812 | 705 | 1.0000 | 0.9993 | 47.5352 |

## qwen_coder, GPU h100, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 607,883 | 9,148 | 327,758 | 287,812 | 897 | 0.0000 | 0.9986 | 23.7676 |
| revisit-gate | 30,709 | 8,773 | 331,607 | 284,338 | 912 | 0.9514 | 0.9986 | 23.7676 |
| revisit-nogate | 1,127 | 0 | 336,905 | 287,813 | 0 | 1.0000 | 0.9986 | 23.7676 |
| revisit-fvw-gate | 318,661 | 22,403 | 314,504 | 287,811 | 3,153 | 0.9989 | 0.9986 | 23.7676 |
| revisit-fvw-nogate | 318,658 | 22,403 | 314,504 | 287,811 | 3,153 | 1.0000 | 0.9986 | 23.7676 |

## qwen_coder, GPU h100, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 607,881 | 33,831 | 303,077 | 287,810 | 4,299 | 0.0000 | 0.9979 | 11.8838 |
| revisit-gate | 51,835 | 16,903 | 326,118 | 281,697 | 1,723 | 0.9175 | 0.9979 | 11.8838 |
| revisit-nogate | 2,526 | 7 | 336,905 | 287,806 | 3 | 1.0000 | 0.9979 | 11.8838 |
| revisit-fvw-gate | 320,026 | 47,346 | 289,634 | 287,738 | 7,203 | 0.9984 | 0.9979 | 11.8838 |
| revisit-fvw-nogate | 320,026 | 47,346 | 289,634 | 287,738 | 7,203 | 1.0000 | 0.9979 | 11.8838 |

## qwen_coder, GPU h100, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 607,880 | 293,907 | 43,003 | 287,808 | 13,384 | 0.0000 | 0.9965 | 4.7468 |
| revisit-gate | 101,590 | 174,742 | 184,234 | 265,742 | 5,292 | 0.8322 | 0.9965 | 4.7468 |
| revisit-nogate | 5,100 | 5,696 | 332,822 | 286,200 | 354 | 1.0000 | 0.9965 | 4.7468 |
| revisit-fvw-gate | 308,224 | 333,571 | 21,308 | 269,839 | 15,179 | 0.9974 | 0.9965 | 4.7468 |
| revisit-fvw-nogate | 308,224 | 333,571 | 21,308 | 269,839 | 15,179 | 1.0000 | 0.9965 | 4.7468 |

## qwen_coder, GPU h100, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 574,395 | 370,395 | 0 | 254,323 | 17,342 | 0.0000 | 0.9903 | 2.3087 |
| revisit-gate | 188,623 | 299,903 | 89,521 | 235,294 | 11,814 | 0.6703 | 0.9903 | 2.3087 |
| revisit-nogate | 10,553 | 31,385 | 319,892 | 273,441 | 1,831 | 1.0000 | 0.9903 | 2.3087 |
| revisit-fvw-gate | 328,532 | 371,697 | 10,175 | 242,846 | 21,853 | 0.8810 | 0.9903 | 2.3087 |
| revisit-fvw-nogate | 297,585 | 373,403 | 9,907 | 241,408 | 22,841 | 1.0000 | 0.9903 | 2.3087 |

## qwen_coder, GPU h100, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 583,191 | 14,316 | 347,281 | 263,121 | 3,511 | 0.0000 | 0.9983 | 15.0775 |
| revisit-gate | 51,383 | 7,817 | 355,436 | 261,465 | 1,632 | 0.9157 | 0.9983 | 15.0775 |
| revisit-nogate | 2,673 | 24 | 361,575 | 263,119 | 1 | 1.0000 | 0.9983 | 15.0775 |
| revisit-fvw-gate | 343,717 | 22,073 | 339,524 | 263,121 | 6,010 | 0.9987 | 0.9983 | 15.0775 |
| revisit-fvw-nogate | 343,717 | 22,073 | 339,524 | 263,121 | 6,010 | 1.0000 | 0.9983 | 15.0775 |

## qwen_coder, GPU h100, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 583,191 | 33,193 | 328,404 | 263,121 | 7,599 | 0.0000 | 0.9976 | 7.5387 |
| revisit-gate | 86,072 | 16,621 | 348,362 | 259,735 | 2,895 | 0.8589 | 0.9976 | 7.5387 |
| revisit-nogate | 3,911 | 83 | 361,558 | 263,077 | 1 | 1.0000 | 0.9976 | 7.5387 |
| revisit-fvw-gate | 344,954 | 37,602 | 323,996 | 263,120 | 9,178 | 0.9982 | 0.9976 | 7.5387 |
| revisit-fvw-nogate | 344,954 | 37,602 | 323,996 | 263,120 | 9,178 | 1.0000 | 0.9976 | 7.5387 |

## qwen_coder, GPU h100, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 583,190 | 58,548 | 303,050 | 263,120 | 10,702 | 0.0000 | 0.9932 | 3.7694 |
| revisit-gate | 152,951 | 71,040 | 298,014 | 255,664 | 6,933 | 0.7351 | 0.9932 | 3.7694 |
| revisit-nogate | 5,549 | 225 | 361,503 | 262,990 | 3 | 1.0000 | 0.9932 | 3.7694 |
| revisit-fvw-gate | 347,433 | 92,349 | 269,267 | 263,102 | 15,820 | 0.9926 | 0.9932 | 3.7694 |
| revisit-fvw-nogate | 346,575 | 92,551 | 269,065 | 263,102 | 15,849 | 1.0000 | 0.9932 | 3.7694 |

## qwen_coder, GPU h100, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 583,188 | 328,505 | 33,097 | 263,116 | 23,218 | 0.0000 | 0.2120 | 1.5056 |
| revisit-gate | 430,874 | 294,405 | 83,025 | 247,288 | 20,985 | 0.2474 | 0.2120 | 1.5056 |
| revisit-nogate | 13,224 | 12,596 | 352,977 | 259,145 | 369 | 1.0000 | 0.2120 | 1.5056 |
| revisit-fvw-gate | 505,471 | 339,618 | 28,900 | 256,200 | 24,511 | 0.2833 | 0.2120 | 1.5056 |
| revisit-fvw-nogate | 340,649 | 348,851 | 35,597 | 240,270 | 30,092 | 1.0000 | 0.2120 | 1.5056 |

## qwen_coder, GPU h100, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-gate | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-nogate | 39,130 | 49,001 | 339,898 | 235,819 | 844 | 1.0000 | 0.0000 | 0.6695 |
| revisit-fvw-gate | 514,428 | 430,362 | 0 | 194,356 | 36,913 | 0.0000 | 0.0000 | 0.6695 |
| revisit-fvw-nogate | 346,540 | 405,460 | 22,356 | 196,902 | 42,823 | 1.0000 | 0.0000 | 0.6695 |

## qwen_traceB, GPU off, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 402,039 | 127,101 | 0 | 151,049 | 0 | 0.0000 | 0.9993 | 36.5141 |
| revisit-gate | 17,786 | 110,003 | 0 | 168,147 | 0 | 0.9551 | 0.9993 | 36.5141 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9993 | 36.5141 |
| revisit-fvw-gate | 402,039 | 127,101 | 0 | 151,049 | 0 | 0.9993 | 0.9993 | 36.5141 |
| revisit-fvw-nogate | 402,039 | 127,101 | 0 | 151,049 | 0 | 1.0000 | 0.9993 | 36.5141 |

## qwen_traceB, GPU off, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 373,236 | 155,904 | 0 | 122,246 | 0 | 0.0000 | 0.9986 | 17.3556 |
| revisit-gate | 25,333 | 141,995 | 0 | 136,155 | 0 | 0.9292 | 0.9986 | 17.3556 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9986 | 17.3556 |
| revisit-fvw-gate | 373,236 | 155,904 | 0 | 122,246 | 0 | 0.9986 | 0.9986 | 17.3556 |
| revisit-fvw-nogate | 373,236 | 155,904 | 0 | 122,246 | 0 | 1.0000 | 0.9986 | 17.3556 |

## qwen_traceB, GPU off, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 338,969 | 190,171 | 0 | 87,979 | 0 | 0.0000 | 0.9979 | 8.2201 |
| revisit-gate | 41,531 | 177,177 | 0 | 100,973 | 0 | 0.8745 | 0.9979 | 8.2201 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9979 | 8.2201 |
| revisit-fvw-gate | 338,969 | 190,171 | 0 | 87,979 | 0 | 0.9978 | 0.9979 | 8.2201 |
| revisit-fvw-nogate | 338,969 | 190,171 | 0 | 87,979 | 0 | 1.0000 | 0.9979 | 8.2201 |

## qwen_traceB, GPU off, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 300,589 | 228,551 | 0 | 49,599 | 0 | 0.0000 | 0.9604 | 2.9543 |
| revisit-gate | 90,940 | 219,936 | 0 | 58,214 | 0 | 0.6802 | 0.9604 | 2.9543 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9604 | 2.9543 |
| revisit-fvw-gate | 300,589 | 228,551 | 0 | 49,599 | 0 | 0.9911 | 0.9604 | 2.9543 |
| revisit-fvw-nogate | 300,589 | 228,551 | 0 | 49,599 | 0 | 1.0000 | 0.9604 | 2.9543 |

## qwen_traceB, GPU off, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 281,916 | 247,224 | 0 | 30,926 | 0 | 0.0000 | 0.2215 | 1.3984 |
| revisit-gate | 202,891 | 242,969 | 0 | 35,181 | 0 | 0.2695 | 0.2215 | 1.3984 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.2215 | 1.3984 |
| revisit-fvw-gate | 281,916 | 247,224 | 0 | 30,926 | 0 | 0.4445 | 0.2215 | 1.3984 |
| revisit-fvw-nogate | 281,916 | 247,224 | 0 | 30,926 | 0 | 1.0000 | 0.2215 | 1.3984 |

## qwen_traceB, GPU off, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 405,516 | 123,624 | 0 | 154,526 | 0 | 0.0000 | 0.9979 | 11.0775 |
| revisit-gate | 43,423 | 110,663 | 0 | 167,487 | 0 | 0.8883 | 0.9979 | 11.0775 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9979 | 11.0775 |
| revisit-fvw-gate | 405,516 | 123,624 | 0 | 154,526 | 0 | 0.9978 | 0.9979 | 11.0775 |
| revisit-fvw-nogate | 405,516 | 123,624 | 0 | 154,526 | 0 | 1.0000 | 0.9979 | 11.0775 |

## qwen_traceB, GPU off, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 376,350 | 152,790 | 0 | 125,360 | 0 | 0.0000 | 0.9958 | 5.3732 |
| revisit-gate | 77,451 | 141,688 | 0 | 136,462 | 0 | 0.7874 | 0.9958 | 5.3732 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.9958 | 5.3732 |
| revisit-fvw-gate | 376,350 | 152,790 | 0 | 125,360 | 0 | 0.9957 | 0.9958 | 5.3732 |
| revisit-fvw-nogate | 376,350 | 152,790 | 0 | 125,360 | 0 | 1.0000 | 0.9958 | 5.3732 |

## qwen_traceB, GPU off, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 341,703 | 187,437 | 0 | 90,713 | 0 | 0.0000 | 0.7583 | 2.5405 |
| revisit-gate | 151,665 | 182,896 | 0 | 95,254 | 0 | 0.5326 | 0.7583 | 2.5405 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.7583 | 2.5405 |
| revisit-fvw-gate | 341,703 | 187,437 | 0 | 90,713 | 0 | 0.9214 | 0.7583 | 2.5405 |
| revisit-fvw-nogate | 341,703 | 187,437 | 0 | 90,713 | 0 | 1.0000 | 0.7583 | 2.5405 |

## qwen_traceB, GPU off, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 304,739 | 224,401 | 0 | 53,749 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-gate | 304,739 | 224,401 | 0 | 53,749 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.0000 | 0.8861 |
| revisit-fvw-gate | 304,739 | 224,401 | 0 | 53,749 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-fvw-nogate | 304,739 | 224,401 | 0 | 53,749 | 0 | 1.0000 | 0.0000 | 0.8861 |

## qwen_traceB, GPU off, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-gate | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-nogate | 0 | 0 | 0 | 278,150 | 0 | 1.0000 | 0.0000 | 0.4269 |
| revisit-fvw-gate | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-fvw-nogate | 286,507 | 242,633 | 0 | 35,517 | 0 | 1.0000 | 0.0000 | 0.4269 |

## qwen_traceB, GPU h100, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 298,313 | 48,806 | 182,021 | 47,323 | 0 | 0.0000 | 0.9993 | 29.3310 |
| revisit-gate | 14,932 | 15,807 | 215,813 | 46,530 | 0 | 0.9520 | 0.9993 | 29.3310 |
| revisit-nogate | 0 | 0 | 230,827 | 47,323 | 0 | 1.0000 | 0.9993 | 29.3310 |
| revisit-fvw-gate | 298,313 | 48,806 | 182,021 | 47,323 | 0 | 0.9993 | 0.9993 | 29.3310 |
| revisit-fvw-nogate | 298,313 | 48,806 | 182,021 | 47,323 | 0 | 1.0000 | 0.9993 | 29.3310 |

## qwen_traceB, GPU h100, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 298,313 | 89,607 | 141,220 | 47,323 | 0 | 0.0000 | 0.9986 | 14.6655 |
| revisit-gate | 23,767 | 14,562 | 217,906 | 45,682 | 0 | 0.9182 | 0.9986 | 14.6655 |
| revisit-nogate | 0 | 0 | 230,827 | 47,323 | 0 | 1.0000 | 0.9986 | 14.6655 |
| revisit-fvw-gate | 298,313 | 89,607 | 141,220 | 47,323 | 0 | 0.9986 | 0.9986 | 14.6655 |
| revisit-fvw-nogate | 298,313 | 89,607 | 141,220 | 47,323 | 0 | 1.0000 | 0.9986 | 14.6655 |

## qwen_traceB, GPU h100, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 298,313 | 102,797 | 128,030 | 47,323 | 0 | 0.0000 | 0.9979 | 7.3327 |
| revisit-gate | 40,537 | 42,852 | 191,666 | 43,632 | 0 | 0.8604 | 0.9979 | 7.3327 |
| revisit-nogate | 0 | 0 | 230,827 | 47,323 | 0 | 1.0000 | 0.9979 | 7.3327 |
| revisit-fvw-gate | 298,313 | 102,797 | 128,030 | 47,323 | 0 | 0.9978 | 0.9979 | 7.3327 |
| revisit-fvw-nogate | 298,313 | 102,797 | 128,030 | 47,323 | 0 | 1.0000 | 0.9979 | 7.3327 |

## qwen_traceB, GPU h100, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 298,311 | 211,222 | 19,607 | 47,321 | 0 | 0.0000 | 0.9576 | 2.9290 |
| revisit-gate | 92,342 | 158,171 | 83,229 | 36,750 | 0 | 0.6747 | 0.9576 | 2.9290 |
| revisit-nogate | 0 | 0 | 230,827 | 47,323 | 0 | 1.0000 | 0.9576 | 2.9290 |
| revisit-fvw-gate | 298,311 | 211,222 | 19,607 | 47,321 | 0 | 0.9899 | 0.9576 | 2.9290 |
| revisit-fvw-nogate | 298,311 | 211,222 | 19,607 | 47,321 | 0 | 1.0000 | 0.9576 | 2.9290 |

## qwen_traceB, GPU h100, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 281,916 | 247,224 | 0 | 30,926 | 0 | 0.0000 | 0.2215 | 1.3984 |
| revisit-gate | 201,706 | 231,598 | 17,215 | 29,337 | 0 | 0.2700 | 0.2215 | 1.3984 |
| revisit-nogate | 0 | 0 | 230,827 | 47,323 | 0 | 1.0000 | 0.2215 | 1.3984 |
| revisit-fvw-gate | 281,916 | 247,224 | 0 | 30,926 | 0 | 0.4445 | 0.2215 | 1.3984 |
| revisit-fvw-nogate | 281,916 | 247,224 | 0 | 30,926 | 0 | 1.0000 | 0.2215 | 1.3984 |

## qwen_traceB, GPU h100, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 302,485 | 59,627 | 167,028 | 51,495 | 0 | 0.0000 | 0.9979 | 8.8732 |
| revisit-gate | 41,443 | 17,369 | 209,322 | 51,459 | 0 | 0.8609 | 0.9979 | 8.8732 |
| revisit-nogate | 0 | 0 | 226,655 | 51,495 | 0 | 1.0000 | 0.9979 | 8.8732 |
| revisit-fvw-gate | 302,485 | 59,627 | 167,028 | 51,495 | 0 | 0.9978 | 0.9979 | 8.8732 |
| revisit-fvw-nogate | 302,485 | 59,627 | 167,028 | 51,495 | 0 | 1.0000 | 0.9979 | 8.8732 |

## qwen_traceB, GPU h100, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 302,484 | 73,284 | 153,371 | 51,495 | 0 | 0.0000 | 0.9922 | 4.4366 |
| revisit-gate | 75,421 | 37,480 | 189,262 | 51,408 | 0 | 0.7468 | 0.9922 | 4.4366 |
| revisit-nogate | 0 | 0 | 226,655 | 51,495 | 0 | 1.0000 | 0.9922 | 4.4366 |
| revisit-fvw-gate | 302,484 | 73,284 | 153,371 | 51,495 | 0 | 0.9957 | 0.9922 | 4.4366 |
| revisit-fvw-nogate | 302,484 | 73,284 | 153,371 | 51,495 | 0 | 1.0000 | 0.9922 | 4.4366 |

## qwen_traceB, GPU h100, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 302,483 | 90,489 | 136,167 | 51,494 | 0 | 0.0000 | 0.6135 | 2.2183 |
| revisit-gate | 155,856 | 75,179 | 151,727 | 51,244 | 0 | 0.4642 | 0.6135 | 2.2183 |
| revisit-nogate | 0 | 0 | 226,655 | 51,495 | 0 | 1.0000 | 0.6135 | 2.2183 |
| revisit-fvw-gate | 302,483 | 90,489 | 136,167 | 51,494 | 0 | 0.8343 | 0.6135 | 2.2183 |
| revisit-fvw-nogate | 302,483 | 90,489 | 136,167 | 51,494 | 0 | 1.0000 | 0.6135 | 2.2183 |

## qwen_traceB, GPU h100, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 302,481 | 201,927 | 24,732 | 51,491 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-gate | 302,481 | 201,927 | 24,732 | 51,491 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-nogate | 0 | 0 | 226,655 | 51,495 | 0 | 1.0000 | 0.0000 | 0.8861 |
| revisit-fvw-gate | 302,481 | 201,927 | 24,732 | 51,491 | 0 | 0.0000 | 0.0000 | 0.8861 |
| revisit-fvw-nogate | 302,481 | 201,927 | 24,732 | 51,491 | 0 | 1.0000 | 0.0000 | 0.8861 |

## qwen_traceB, GPU h100, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-gate | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-nogate | 0 | 0 | 226,655 | 51,495 | 0 | 1.0000 | 0.0000 | 0.4269 |
| revisit-fvw-gate | 286,507 | 242,633 | 0 | 35,517 | 0 | 0.0000 | 0.0000 | 0.4269 |
| revisit-fvw-nogate | 286,507 | 242,633 | 0 | 35,517 | 0 | 1.0000 | 0.0000 | 0.4269 |

## conversation, GPU off, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 536,791 | 22,751 | 0 | 188,507 | 0 | 0.0000 | 0.9986 | 84.7746 |
| revisit-gate | 536,791 | 22,751 | 0 | 188,507 | 0 | 0.9978 | 0.9986 | 84.7746 |
| revisit-nogate | 536,791 | 22,751 | 0 | 188,507 | 0 | 1.0000 | 0.9986 | 84.7746 |
| revisit-fvw-gate | 536,791 | 22,751 | 0 | 188,507 | 0 | 0.9978 | 0.9986 | 84.7746 |
| revisit-fvw-nogate | 536,791 | 22,751 | 0 | 188,507 | 0 | 1.0000 | 0.9986 | 84.7746 |

## conversation, GPU off, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 535,732 | 23,810 | 0 | 187,448 | 0 | 0.0000 | 0.9986 | 42.2923 |
| revisit-gate | 535,732 | 23,810 | 0 | 187,448 | 0 | 0.9978 | 0.9986 | 42.2923 |
| revisit-nogate | 535,732 | 23,810 | 0 | 187,448 | 0 | 1.0000 | 0.9986 | 42.2923 |
| revisit-fvw-gate | 535,732 | 23,810 | 0 | 187,448 | 0 | 0.9978 | 0.9986 | 42.2923 |
| revisit-fvw-nogate | 535,732 | 23,810 | 0 | 187,448 | 0 | 1.0000 | 0.9986 | 42.2923 |

## conversation, GPU off, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 535,361 | 24,181 | 0 | 187,077 | 0 | 0.0000 | 0.9986 | 21.1338 |
| revisit-gate | 535,361 | 24,181 | 0 | 187,077 | 0 | 0.9978 | 0.9986 | 21.1338 |
| revisit-nogate | 535,361 | 24,181 | 0 | 187,077 | 0 | 1.0000 | 0.9986 | 21.1338 |
| revisit-fvw-gate | 535,361 | 24,181 | 0 | 187,077 | 0 | 0.9978 | 0.9986 | 21.1338 |
| revisit-fvw-nogate | 535,361 | 24,181 | 0 | 187,077 | 0 | 1.0000 | 0.9986 | 21.1338 |

## conversation, GPU off, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,861 | 24,681 | 0 | 186,577 | 0 | 0.0000 | 0.9986 | 8.4416 |
| revisit-gate | 534,861 | 24,681 | 0 | 186,577 | 0 | 0.9978 | 0.9986 | 8.4416 |
| revisit-nogate | 534,861 | 24,681 | 0 | 186,577 | 0 | 1.0000 | 0.9986 | 8.4416 |
| revisit-fvw-gate | 534,861 | 24,681 | 0 | 186,577 | 0 | 0.9978 | 0.9986 | 8.4416 |
| revisit-fvw-nogate | 534,861 | 24,681 | 0 | 186,577 | 0 | 1.0000 | 0.9986 | 8.4416 |

## conversation, GPU off, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.0000 | 0.9943 | 4.2060 |
| revisit-gate | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.9946 | 0.9943 | 4.2060 |
| revisit-nogate | 532,197 | 27,345 | 0 | 183,913 | 0 | 1.0000 | 0.9943 | 4.2060 |
| revisit-fvw-gate | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.9946 | 0.9943 | 4.2060 |
| revisit-fvw-nogate | 532,197 | 27,345 | 0 | 183,913 | 0 | 1.0000 | 0.9943 | 4.2060 |

## conversation, GPU off, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 536,797 | 22,745 | 0 | 188,513 | 0 | 0.0000 | 0.9986 | 27.4014 |
| revisit-gate | 536,797 | 22,745 | 0 | 188,513 | 0 | 0.9978 | 0.9986 | 27.4014 |
| revisit-nogate | 536,797 | 22,745 | 0 | 188,513 | 0 | 1.0000 | 0.9986 | 27.4014 |
| revisit-fvw-gate | 536,797 | 22,745 | 0 | 188,513 | 0 | 0.9978 | 0.9986 | 27.4014 |
| revisit-fvw-nogate | 536,797 | 22,745 | 0 | 188,513 | 0 | 1.0000 | 0.9986 | 27.4014 |

## conversation, GPU off, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 535,695 | 23,847 | 0 | 187,411 | 0 | 0.0000 | 0.9982 | 13.2993 |
| revisit-gate | 535,695 | 23,847 | 0 | 187,411 | 0 | 0.9976 | 0.9982 | 13.2993 |
| revisit-nogate | 535,695 | 23,847 | 0 | 187,411 | 0 | 1.0000 | 0.9982 | 13.2993 |
| revisit-fvw-gate | 535,695 | 23,847 | 0 | 187,411 | 0 | 0.9976 | 0.9982 | 13.2993 |
| revisit-fvw-nogate | 535,695 | 23,847 | 0 | 187,411 | 0 | 1.0000 | 0.9982 | 13.2993 |

## conversation, GPU off, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,765 | 24,777 | 0 | 186,481 | 0 | 0.0000 | 0.9954 | 6.6461 |
| revisit-gate | 534,765 | 24,777 | 0 | 186,481 | 0 | 0.9954 | 0.9954 | 6.6461 |
| revisit-nogate | 534,765 | 24,777 | 0 | 186,481 | 0 | 1.0000 | 0.9954 | 6.6461 |
| revisit-fvw-gate | 534,765 | 24,777 | 0 | 186,481 | 0 | 0.9954 | 0.9954 | 6.6461 |
| revisit-fvw-nogate | 534,765 | 24,777 | 0 | 186,481 | 0 | 1.0000 | 0.9954 | 6.6461 |

## conversation, GPU off, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 532,340 | 27,202 | 0 | 184,056 | 0 | 0.0000 | 0.9682 | 2.5788 |
| revisit-gate | 532,340 | 27,202 | 0 | 184,056 | 0 | 0.9903 | 0.9682 | 2.5788 |
| revisit-nogate | 532,340 | 27,202 | 0 | 184,056 | 0 | 1.0000 | 0.9682 | 2.5788 |
| revisit-fvw-gate | 532,340 | 27,202 | 0 | 184,056 | 0 | 0.9903 | 0.9682 | 2.5788 |
| revisit-fvw-nogate | 532,340 | 27,202 | 0 | 184,056 | 0 | 1.0000 | 0.9682 | 2.5788 |

## conversation, GPU off, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.0000 | 0.0727 | 1.2816 |
| revisit-gate | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.2489 | 0.0727 | 1.2816 |
| revisit-nogate | 520,790 | 38,752 | 0 | 172,506 | 0 | 1.0000 | 0.0727 | 1.2816 |
| revisit-fvw-gate | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.2489 | 0.0727 | 1.2816 |
| revisit-fvw-nogate | 520,790 | 38,752 | 0 | 172,506 | 0 | 1.0000 | 0.0727 | 1.2816 |

## conversation, GPU h100, 1 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.0000 | 0.9986 | 84.5352 |
| revisit-gate | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.9978 | 0.9986 | 84.5352 |
| revisit-nogate | 534,647 | 22 | 24,873 | 186,363 | 0 | 1.0000 | 0.9986 | 84.5352 |
| revisit-fvw-gate | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.9978 | 0.9986 | 84.5352 |
| revisit-fvw-nogate | 534,647 | 22 | 24,873 | 186,363 | 0 | 1.0000 | 0.9986 | 84.5352 |

## conversation, GPU h100, 1 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.0000 | 0.9986 | 42.2676 |
| revisit-gate | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.9978 | 0.9986 | 42.2676 |
| revisit-nogate | 534,647 | 22 | 24,873 | 186,363 | 0 | 1.0000 | 0.9986 | 42.2676 |
| revisit-fvw-gate | 534,647 | 22 | 24,873 | 186,363 | 0 | 0.9978 | 0.9986 | 42.2676 |
| revisit-fvw-nogate | 534,647 | 22 | 24,873 | 186,363 | 0 | 1.0000 | 0.9986 | 42.2676 |

## conversation, GPU h100, 1 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,647 | 24,173 | 722 | 186,363 | 0 | 0.0000 | 0.9986 | 21.1338 |
| revisit-gate | 534,647 | 24,173 | 722 | 186,363 | 0 | 0.9978 | 0.9986 | 21.1338 |
| revisit-nogate | 534,647 | 24,173 | 722 | 186,363 | 0 | 1.0000 | 0.9986 | 21.1338 |
| revisit-fvw-gate | 534,647 | 24,173 | 722 | 186,363 | 0 | 0.9978 | 0.9986 | 21.1338 |
| revisit-fvw-nogate | 534,647 | 24,173 | 722 | 186,363 | 0 | 1.0000 | 0.9986 | 21.1338 |

## conversation, GPU h100, 1 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 534,647 | 24,681 | 214 | 186,363 | 0 | 0.0000 | 0.9986 | 8.4416 |
| revisit-gate | 534,647 | 24,681 | 214 | 186,363 | 0 | 0.9978 | 0.9986 | 8.4416 |
| revisit-nogate | 534,647 | 24,681 | 214 | 186,363 | 0 | 1.0000 | 0.9986 | 8.4416 |
| revisit-fvw-gate | 534,647 | 24,681 | 214 | 186,363 | 0 | 0.9978 | 0.9986 | 8.4416 |
| revisit-fvw-nogate | 534,647 | 24,681 | 214 | 186,363 | 0 | 1.0000 | 0.9986 | 8.4416 |

## conversation, GPU h100, 1 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.0000 | 0.9943 | 4.2060 |
| revisit-gate | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.9946 | 0.9943 | 4.2060 |
| revisit-nogate | 532,197 | 27,345 | 0 | 183,913 | 0 | 1.0000 | 0.9943 | 4.2060 |
| revisit-fvw-gate | 532,197 | 27,345 | 0 | 183,913 | 0 | 0.9946 | 0.9943 | 4.2060 |
| revisit-fvw-nogate | 532,197 | 27,345 | 0 | 183,913 | 0 | 1.0000 | 0.9943 | 4.2060 |

## conversation, GPU h100, 4 instance(s), CPU 5 GiB (142 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 531,445 | 174 | 27,923 | 183,161 | 0 | 0.0000 | 0.9986 | 25.8239 |
| revisit-gate | 531,445 | 174 | 27,923 | 183,161 | 0 | 0.9978 | 0.9986 | 25.8239 |
| revisit-nogate | 531,445 | 174 | 27,923 | 183,161 | 0 | 1.0000 | 0.9986 | 25.8239 |
| revisit-fvw-gate | 531,445 | 174 | 27,923 | 183,161 | 0 | 0.9978 | 0.9986 | 25.8239 |
| revisit-fvw-nogate | 531,445 | 174 | 27,923 | 183,161 | 0 | 1.0000 | 0.9986 | 25.8239 |

## conversation, GPU h100, 4 instance(s), CPU 10 GiB (284 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 531,445 | 538 | 27,559 | 183,161 | 0 | 0.0000 | 0.9982 | 12.9120 |
| revisit-gate | 531,445 | 538 | 27,559 | 183,161 | 0 | 0.9976 | 0.9982 | 12.9120 |
| revisit-nogate | 531,445 | 538 | 27,559 | 183,161 | 0 | 1.0000 | 0.9982 | 12.9120 |
| revisit-fvw-gate | 531,445 | 538 | 27,559 | 183,161 | 0 | 0.9976 | 0.9982 | 12.9120 |
| revisit-fvw-nogate | 531,445 | 538 | 27,559 | 183,161 | 0 | 1.0000 | 0.9982 | 12.9120 |

## conversation, GPU h100, 4 instance(s), CPU 20 GiB (568 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 531,445 | 24,767 | 3,330 | 183,161 | 0 | 0.0000 | 0.9954 | 6.4560 |
| revisit-gate | 531,445 | 24,767 | 3,330 | 183,161 | 0 | 0.9954 | 0.9954 | 6.4560 |
| revisit-nogate | 531,445 | 24,767 | 3,330 | 183,161 | 0 | 1.0000 | 0.9954 | 6.4560 |
| revisit-fvw-gate | 531,445 | 24,767 | 3,330 | 183,161 | 0 | 0.9954 | 0.9954 | 6.4560 |
| revisit-fvw-nogate | 531,445 | 24,767 | 3,330 | 183,161 | 0 | 1.0000 | 0.9954 | 6.4560 |

## conversation, GPU h100, 4 instance(s), CPU 50 GiB (1422 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 531,445 | 27,262 | 835 | 183,161 | 0 | 0.0000 | 0.9679 | 2.5788 |
| revisit-gate | 531,445 | 27,262 | 835 | 183,161 | 0 | 0.9903 | 0.9679 | 2.5788 |
| revisit-nogate | 531,445 | 27,262 | 835 | 183,161 | 0 | 1.0000 | 0.9679 | 2.5788 |
| revisit-fvw-gate | 531,445 | 27,262 | 835 | 183,161 | 0 | 0.9903 | 0.9679 | 2.5788 |
| revisit-fvw-nogate | 531,445 | 27,262 | 835 | 183,161 | 0 | 1.0000 | 0.9679 | 2.5788 |

## conversation, GPU h100, 4 instance(s), CPU 100 GiB (2844 chunks)

| policy | CPU inserts | local | gpu_skip | GET | local, turn 2 | gate-on share | native ρ ≥ 1 share | native ρ max |
|---|---|---|---|---|---|---|---|---|
| native | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.0000 | 0.0727 | 1.2816 |
| revisit-gate | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.2489 | 0.0727 | 1.2816 |
| revisit-nogate | 520,790 | 38,752 | 0 | 172,506 | 0 | 1.0000 | 0.0727 | 1.2816 |
| revisit-fvw-gate | 520,790 | 38,752 | 0 | 172,506 | 0 | 0.2489 | 0.0727 | 1.2816 |
| revisit-fvw-nogate | 520,790 | 38,752 | 0 | 172,506 | 0 | 1.0000 | 0.0727 | 1.2816 |
