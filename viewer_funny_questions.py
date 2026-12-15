#!/usr/bin/env python3
"""
Visualizador interactivo de preguntas divertidas.
Navega, ve ejemplos y obtén ideas.
"""
import json
from typing import List, Dict

class FunnyQuestionsViewer:
    """Visualizador de preguntas divertidas."""
    
    def __init__(self):
        """Inicializar con datos."""
        with open("weekly_questions_funny.json", "r", encoding="utf-8") as f:
            data = json.load(f)
        
        self.questions = data["funny_questions"]
        self.categories = self._organize_by_category()
    
    def _organize_by_category(self) -> Dict[str, List]:
        """Organizar preguntas por categoría."""
        cats = {}
        for q in self.questions:
            cat = q["category"]
            if cat not in cats:
                cats[cat] = []
            cats[cat].append(q)
        return cats
    
    def show_banner(self):
        """Mostrar banner."""
        print("\n" + "="*70)
        print("🎉 PREGUNTAS DIVERTIDAS Y ABSURDAS - VIEWER 🎉".center(70))
        print("="*70 + "\n")
    
    def show_menu(self):
        """Mostrar menú principal."""
        print("\n📋 MENÚ PRINCIPAL:\n")
        print("  1. Ver todas las preguntas")
        print("  2. Ver por categoría")
        print("  3. Ver pregunta aleatoria")
        print("  4. Buscar pregunta")
        print("  5. Ver estadísticas")
        print("  6. Ver ejemplos de respuestas")
        print("  0. Salir")
        print()
    
    def show_all_questions(self):
        """Mostrar todas las preguntas."""
        print("\n" + "="*70)
        print("📚 TODAS LAS 25 PREGUNTAS DIVERTIDAS")
        print("="*70 + "\n")
        
        for i, q in enumerate(self.questions, 1):
            cat_emoji = {
                "Absurdo y Diversión": "🎭",
                "Bromas y Risas": "😂",
                "Juegos y Fantasía": "🎮",
                "Fantasía y Aventura": "⚔️",
                "Observación Divertida": "👀",
            }.get(q["category"], "✨")
            
            print(f"{i:2d}. {cat_emoji} [{q['category']}]")
            print(f"    {q['text']}\n")
    
    def show_by_category(self):
        """Mostrar agrupadas por categoría."""
        print("\n" + "="*70)
        print("🏷️ PREGUNTAS POR CATEGORÍA")
        print("="*70 + "\n")
        
        for cat in sorted(self.categories.keys()):
            questions = self.categories[cat]
            print(f"\n🎯 {cat} ({len(questions)} preguntas)\n")
            
            for i, q in enumerate(questions, 1):
                print(f"  {i}. {q['text']}\n")
    
    def show_random_question(self):
        """Mostrar pregunta aleatoria."""
        import random
        
        q = random.choice(self.questions)
        
        print("\n" + "="*70)
        print("🎲 PREGUNTA ALEATORIA")
        print("="*70)
        print(f"\n📌 Categoría: {q['category']}")
        print(f"📝 Pregunta:\n\n   {q['text']}\n")
        print("="*70 + "\n")
    
    def search_question(self):
        """Buscar preguntas por keyword."""
        keyword = input("\n🔍 Escribe la palabra clave a buscar: ").strip().lower()
        
        if not keyword:
            print("❌ Debes escribir algo.")
            return
        
        results = [q for q in self.questions if keyword in q["text"].lower()]
        
        if not results:
            print(f"❌ No se encontraron preguntas con '{keyword}'")
            return
        
        print(f"\n✅ Se encontraron {len(results)} pregunta(s):\n")
        for i, q in enumerate(results, 1):
            print(f"{i}. [{q['category']}]")
            print(f"   {q['text']}\n")
    
    def show_statistics(self):
        """Mostrar estadísticas."""
        total = len(self.questions)
        avg_length = sum(len(q["text"]) for q in self.questions) // total
        min_length = min(len(q["text"]) for q in self.questions)
        max_length = max(len(q["text"]) for q in self.questions)
        
        print("\n" + "="*70)
        print("📊 ESTADÍSTICAS")
        print("="*70 + "\n")
        
        print(f"Total de preguntas: {total}")
        print(f"Categorías: {len(self.categories)}\n")
        
        print("Distribución por categoría:")
        for cat in sorted(self.categories.keys(), 
                         key=lambda c: len(self.categories[c]), reverse=True):
            count = len(self.categories[cat])
            bar = "█" * count
            print(f"  {cat:25s}: {bar} ({count})")
        
        print(f"\nLongitud de preguntas:")
        print(f"  Promedio:  {avg_length} caracteres")
        print(f"  Mínimo:    {min_length} caracteres")
        print(f"  Máximo:    {max_length} caracteres\n")
    
    def show_response_examples(self):
        """Mostrar ejemplos de respuestas."""
        examples = {
            "¿Cuál es tu superpoder secreto que solo yo conozco?": [
                "¡Puedes hacer que el tiempo se detenga cuando bailas!",
                "¡Tu superpoder es hacer que todos se enamoren de ti!",
                "¡Puedes volar, pero solo cuando nadie te ve!",
            ],
            "Si tuvieras que elegir entre yo y una pizza gigante, ¿cuántas rodajas debería tener para ganarte?": [
                "Una pizza nunca podría compararse contigo... pero 100 rodajas lo harían!",
                "Me quedaría contigo sin pizza, pero con pizza es un dilema real 😂",
                "Depende... ¿qué tipo de pizza?",
            ],
            "¿En qué videojuego oldschool crees que yo sería un NPC memorable?": [
                "¡En Mortal Kombat como el personaje que todos aman!",
                "¡En Pac-Man como la boca que todos persiguen!",
                "¡En Tetris como la pieza que siempre viene perfecta!",
            ],
            "Si fueras una comida, ¿cuál serías y cómo me comerías?": [
                "Sería chocolate, derretible y adictivo 😄",
                "Sería chicle, pegajoso y difícil de sacarte 😂",
                "Sería helado, necesitarías lamerme para mantenerme 🍦",
            ],
            "¿Qué baile completamente vergonzoso te atraparía haciendo?": [
                "El baile de la victoria del ajedrez",
                "Mi versión personal del Meme de la danza del tubo",
                "El baile que hago cuando creo que nadie me ve 💃",
            ],
        }
        
        print("\n" + "="*70)
        print("💡 EJEMPLOS DE RESPUESTAS DIVERTIDAS")
        print("="*70 + "\n")
        
        for question, responses in examples.items():
            print(f"❓ {question}\n")
            for i, response in enumerate(responses, 1):
                print(f"   • {response}")
            print()
    
    def run(self):
        """Ejecutar viewer interactivo."""
        self.show_banner()
        
        while True:
            self.show_menu()
            choice = input("Elige una opción (0-6): ").strip()
            
            if choice == "0":
                print("\n¡Hasta pronto! 👋\n")
                break
            elif choice == "1":
                self.show_all_questions()
            elif choice == "2":
                self.show_by_category()
            elif choice == "3":
                self.show_random_question()
            elif choice == "4":
                self.search_question()
            elif choice == "5":
                self.show_statistics()
            elif choice == "6":
                self.show_response_examples()
            else:
                print("❌ Opción no válida. Intenta de nuevo.")
            
            input("\nPresiona ENTER para continuar...")


if __name__ == "__main__":
    try:
        viewer = FunnyQuestionsViewer()
        viewer.run()
    except FileNotFoundError:
        print("❌ Error: No se encontró weekly_questions_funny.json")
        print("Asegúrate de estar en el directorio correcto.\n")
    except Exception as e:
        print(f"❌ Error: {e}\n")
