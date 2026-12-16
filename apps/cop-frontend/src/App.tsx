export function App() {
  return (
    <div className="min-h-screen flex flex-col bg-slate-50 text-slate-900 dark:bg-slate-950 dark:text-slate-100">
      <div className="w-full bg-emerald-800 text-white text-center text-xs font-semibold tracking-widest py-1 uppercase">
        NATO UNCLASSIFIED — PHASE 1 SKELETON
      </div>
      <main className="flex-1 flex items-center justify-center p-6">
        <section className="max-w-xl w-full border border-slate-300 dark:border-slate-700 bg-white dark:bg-slate-900 p-6">
          <h1 className="text-lg font-semibold tracking-tight">
            AegisC2 Common Operational Picture (COP)
          </h1>
          <p className="mt-2 text-sm text-slate-600 dark:text-slate-400">
            Monorepo frontend skeleton initialized. 2D Leaflet and 3D CesiumJS tactical map
            layers, STOMP live feeds, and STANAG 4774/4778 role switching are scheduled for Phase 4.
          </p>
        </section>
      </main>
    </div>
  );
}
