import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "TokenLedger Console — LLM Billing & Double-Entry Ledger",
  description:
    "Live observability and chaos console for TokenLedger: nanodollar double-entry accounting, pre-flight credit holds, Stripe webhooks, and 3-way reconciliation.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen antialiased selection:bg-emerald-500/30 selection:text-emerald-100">
        {children}
      </body>
    </html>
  );
}
