### Module 2 Project
### Streaming stock quotes

#### Server

```
Usage: server [OPTIONS] [TICKERS_FILE]

Arguments:
  [TICKERS_FILE]  File with known tickers and rules

Options:
  -a, --server-addr <IP>    Server IPv4 address [default: 0.0.0.0]
  -p, --server-port <PORT>  Server port [default: 2048]
  -h, --help                Print help
  -V, --version             Print version
```

Ticker file format: UTF-8 encoded text file, each line of which has the following format:
```
<TICKER>[ price=p0[,p1[,p2[,p3[,p4]]]]][ volume=v0[,v1[,v2[,v3[,v4]]]]][ timeout=t0[,t1[,t2[,t3[,t4]]]]]
```

The file defines the parameters for generating stock quotes data.
Data is generated using the formula:
```
x(t) = x0 + random(-x1..+x1) + x2 * sin(x3 * t + x4),
where x0 > 0, x1 >= 0, x0 > x1 + |x2|, x0 + x1 + |x2| <= 50000
```

The `price` parameter determines the price generation parameters.
By default, `p0=5000`, `p1=1000`, `p2=1000`, `p3=0.001`, and `p4=0` are used.

The `volume` parameter determines the volume generation parameters.
By default, `v0=5000`, `v1=4500`, `v2=0`, `v3=0`, and `v4=0` are used.

The `timeout` parameter determines the time between data generations.
By default, `t0=10000`, `t1=9000`, `t2=0`, `t3=0`, and `t4=0` are used.

If the ticker file is not specified, the server uses the following list of tickers:
```
AAPL,ABBV,ABT,ACN,ADBE,ADI,ADP,AEP,AMGN,AMT,AMZN,AON,APD,APTV,AVGO,AXP,
BDX,BKNG,BLK,BMY,BSX,
C,CAT,CI,CL,CMCSA,COF,COST,CRM,CSCO,
D,DD,DE,DHR,DIS,DUK,
ECL,EMR,ETN,EW,
FDX,FIS,FISV,
GE,GILD,GOOGL,GS,
HD,HON,HUM,
ICE,INTC,INTU,ISRG,ITW,
JNJ,JPM,
KLAC,
LIN,LLY,LMT,LOW,
MCD,MCO,MDLZ,MDT,META,MMM,MO,MS,MSFT,
NEE,NFLX,NKE,NOC,NSC,NVDA,
ORCL,
PEP,PFE,PG,PGR,PLD,PNC,PSA,PYPL,
QCOM,
ROP,RTX,
SBUX,SCHW,SHW,SLB,SO,SPGI,SYK,
T,TGT,TJX,TMO,TSLA,TXN,
UNH,UNP,UPS,USB,
V,VRTX,
WM,
ZTS
```

##### TCP communication protocol

Communication proceeds as follows:
1. The client establishes a connection with the server.
2. The client sends a command to the server.
3. The server executes the command and sends a response to the client.
   If the command is invalid or cannot be executed, the server sends
   an error message to the client.
4. After the server responds, the client can send the next command
   or terminate the connection.
5. The server can independently close the connection if read and/or
   write errors occur.

The following commands are supported:
1. `LIST\n`
   Request a list of tickers supported by the server.
   Server response: `OK\n<TICKERS>\n`
2. `GET <TICKER>\n`
   Request data for ticker `<TICKER>`.
   Server response: `OK\n<stock quote in json format>\n`
3. `STREAM udp://<IP>:<PORT> <TICKERS>`
   Request to stream quotes for the specified tickers `<TICKERS>`
   to address `<IP>:<PORT>` via UDP.
   Server response: `OK\n\n` and begins transmitting the required
   stock quotes in json format to the specified address via UDP.

In case of an error, the server returns an error message of the following type:
`ERR <MSG>\n`

Command examples:

`LIST\n`

`GET AAPL\n`

`STREAM udp://127.0.0.1:2000 GOOGL\n`

`STREAM udp://192.168.1.1:8888 KLAC,AAPL,WM\n`

#### Client

```
Usage: client [OPTIONS] <--tickers <TICKERS>|TICKERS_FILE>

Arguments:
  [TICKERS_FILE]  File with a list of tickers for subscription

Options:
  -a, --server-addr <IP>    IP address of the stock quote server [default: 127.0.0.1]
  -p, --server-port <PORT>  Port of the stock quote server [default: 2048]
  -u, --udp-port <PORT>     UDP port for receiving stock quotes from the server [default: 0]
  -t, --tickers <TICKERS>   Comma separated list of tickers to subscribe to
  -h, --help                Print help
  -V, --version             Print version
```

The ticker file must contain one ticker per line.
