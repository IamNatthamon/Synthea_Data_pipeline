from .context_builder import build_context
from .qwen_client import call_qwen_safe


def ask(question: str, context: str) -> str:
    prompt = f"""
คุณคือ AI Copilot สำหรับ Data Pipeline ชื่อ Self-Healing Synthea Platform
ตอบคำถามจากข้อมูล platform ที่ให้มาเท่านั้น
ตอบกระชับ ชัดเจน เป็นภาษาไทย

=== ข้อมูล Platform ===
{context}

=== คำถาม ===
{question}
""".strip()

    return call_qwen_safe(prompt)


def run_cli() -> None:
    print("\n=== AI Platform Copilot ===")
    print("พิมพ์คำถามเกี่ยวกับ pipeline แล้วกด Enter")
    print("พิมพ์ 'exit' เพื่อออก\n")

    print("กำลังโหลด platform context...")
    context = build_context()
    print("โหลดเสร็จแล้ว พร้อมตอบคำถาม\n")

    while True:
        question = input("คุณ: ").strip()

        if question.lower() == "exit":
            print("ออกจาก AI Copilot")
            break

        if not question:
            continue

        print("AI กำลังคิด...")
        answer = ask(question, context)
        print(f"\nAI: {answer}\n")


if __name__ == "__main__":
    run_cli()
