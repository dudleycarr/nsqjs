/**
 * Minimal O(1) amortized FIFO queue backed by an array and head cursor.
 * Avoids O(n) Array.prototype.shift() under deep queues and pipelining.
 */
export class FifoQueue<T> {
  #items: Array<T | undefined> = [];
  #head = 0;

  get length(): number {
    return this.#items.length - this.#head;
  }

  push(item: T): void {
    this.#items.push(item);
  }

  shift(): T | undefined {
    if (this.#head >= this.#items.length) return undefined;
    const item = this.#items[this.#head]!;
    this.#items[this.#head] = undefined;
    this.#head++;
    if (this.#head === this.#items.length) {
      this.#items.length = 0;
      this.#head = 0;
    } else if (this.#head >= 64 && this.#head * 2 >= this.#items.length) {
      this.#items = this.#items.slice(this.#head);
      this.#head = 0;
    }
    return item;
  }

  peek(): T | undefined {
    return this.#head < this.#items.length ? this.#items[this.#head] : undefined;
  }

  remove(item: T): boolean {
    for (let i = this.#head; i < this.#items.length; i++) {
      if (this.#items[i] === item) {
        this.#items.splice(i, 1);
        return true;
      }
    }
    return false;
  }

  clear(): void {
    this.#items.length = 0;
    this.#head = 0;
  }
}
