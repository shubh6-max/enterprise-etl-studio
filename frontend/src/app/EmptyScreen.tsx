/** Screen not built yet: says what it is and when it arrives. */
export function EmptyScreen({ title, body }: { title: string; body: string }) {
  return (
    <section className="p-10">
      <h1 className="font-display text-2xl font-light">{title}</h1>
      <p className="mt-2 text-grey">{body}</p>
    </section>
  )
}
