import type { APIRoute, GetStaticPaths } from "astro";

const charts = import.meta.glob<string>("../../../../../docs/evidence/**/*.svg", { query: "?raw", import: "default", eager: true });

export const getStaticPaths: GetStaticPaths = () =>
  Object.entries(charts).map(([path, svg]) => ({
    params: { chart: path.replace(/^.*docs\/evidence\//, "").replace(/\.svg$/, "") },
    props: { svg },
  }));

export const GET: APIRoute = ({ props }) => new Response(props.svg, { headers: { "Content-Type": "image/svg+xml" } });
