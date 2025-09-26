"use client";
import { useEffect, useState } from "react";
import {
  LineChart,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  CartesianGrid,
  ResponsiveContainer,
} from "recharts";

export default function Dashboard() {
  const [tokens, setTokens] = useState([]);
  const [latest, setLatest] = useState({});
  const [selectedToken, setSelectedToken] = useState(null);
  const [history, setHistory] = useState([]);

  // Fetch token list
  useEffect(() => {
    fetch("http://localhost:5000/tokens")
      .then((res) => res.json())
      .then(setTokens)
      .catch(console.error);
  }, []);

  // Fetch latest RSI values
  useEffect(() => {
    fetch("http://localhost:5000/latest")
      .then((res) => res.json())
      .then(setLatest)
      .catch(console.error);
  }, []);

  // Fetch history when token selected
  useEffect(() => {
    if (!selectedToken) return;
    fetch(`http://localhost:5000/history/${selectedToken}`)
      .then((res) => res.json())
      .then(setHistory)
      .catch(console.error);
  }, [selectedToken]);

  return (
    <div style={{ padding: "20px", fontFamily: "sans-serif" }}>
      <h1>📊 RSI Dashboard</h1>

      {/* Token Selector */}
      <div style={{ marginBottom: "20px" }}>
        <label style={{ marginRight: "10px" }}>Select Token:</label>
        <select
          onChange={(e) => setSelectedToken(e.target.value)}
          value={selectedToken || ""}
        >
          <option value="">-- Choose a token --</option>
          {tokens.map((t) => (
            <option key={t} value={t}>
              {t}
            </option>
          ))}
        </select>
      </div>

      {/* Latest RSI Table */}
      <h2>Latest RSI</h2>
      <table border="1" cellPadding="6" style={{ marginBottom: "20px" }}>
        <thead>
          <tr>
            <th>Token</th>
            <th>RSI</th>
            <th>Timestamp</th>
          </tr>
        </thead>
        <tbody>
          {Object.entries(latest).map(([token, data]) => (
            <tr key={token}>
              <td>{token}</td>
              <td>{data?.rsi !== undefined ? data.rsi.toFixed(2) : "N/A"}</td>
              <td>{new Date(data.rsiTimestamp).toLocaleString()}</td>
            </tr>
          ))}
        </tbody>
      </table>

      {/* RSI History Graph */}
      {selectedToken && (
        <div>
          <h2>RSI History for {selectedToken}</h2>
          <ResponsiveContainer width="100%" height={400}>
            <LineChart data={history}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis
                dataKey="timestamp"
                tickFormatter={(t) => new Date(t).toLocaleTimeString()}
              />
              <YAxis domain={[0, 100]} />
              <Tooltip
                labelFormatter={(t) => new Date(t).toLocaleString()}
                formatter={(value) => value.toFixed(2)}
              />
              <Line type="monotone" dataKey="rsi" stroke="#8884d8" />
            </LineChart>
          </ResponsiveContainer>
        </div>
      )}
    </div>
  );
}
