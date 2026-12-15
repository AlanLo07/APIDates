#!/usr/bin/env python3
"""
Utilities for Weekly Questions CRUD testing and management.
Provides helper functions for common operations.
"""
import json
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional
import boto3
from botocore.exceptions import ClientError


class WeeklyQuestionsManager:
    """Manager for WeeklyQuestions DynamoDB operations."""
    
    def __init__(self, table_name: str = "WeeklyQuestionsTable", region: str = "us-east-1"):
        """Initialize the manager with DynamoDB table."""
        self.dynamodb = boto3.resource("dynamodb", region_name=region)
        self.table = self.dynamodb.Table(table_name)
        self.table_name = table_name
    
    @staticmethod
    def generate_uuid() -> str:
        """Generate a valid UUID v4."""
        return str(uuid.uuid4())
    
    @staticmethod
    def now_iso() -> str:
        """Get current timestamp in ISO 8601 format."""
        return datetime.now(timezone.utc).isoformat()
    
    def create_question(
        self,
        text: str,
        category: str,
        created_by: str = "admin",
        question_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Create a new question in the catalog.
        
        Args:
            text: Question text (max 1000 chars)
            category: Question category (max 60 chars)
            created_by: User ID who created it
            question_id: Optional UUID (auto-generated if not provided)
        
        Returns:
            Created question item
        """
        if len(text) > 1000:
            raise ValueError(f"Text exceeds 1000 characters: {len(text)}")
        if len(category) > 60:
            raise ValueError(f"Category exceeds 60 characters: {len(category)}")
        
        q_id = question_id or self.generate_uuid()
        now = self.now_iso()
        
        item = {
            "PK": "CATALOG",
            "SK": f"QUESTION#{q_id}",
            "id": q_id,
            "text": text,
            "category": category,
            "version": 1,
            "createdAt": now,
            "updatedAt": now,
            "createdBy": created_by,
            "updatedBy": created_by,
        }
        
        try:
            self.table.put_item(Item=item, ConditionExpression="attribute_not_exists(PK)")
            return item
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise ValueError(f"Question with ID {q_id} already exists")
            raise
    
    def get_question(self, question_id: str) -> Optional[Dict[str, Any]]:
        """Get a single question by ID."""
        response = self.table.get_item(
            Key={"PK": "CATALOG", "SK": f"QUESTION#{question_id}"},
            ConsistentRead=True
        )
        return response.get("Item")
    
    def list_all_questions(self) -> List[Dict[str, Any]]:
        """List all questions in the catalog."""
        response = self.table.query(
            KeyConditionExpression="PK = :pk AND begins_with(SK, :sk)",
            ExpressionAttributeValues={
                ":pk": "CATALOG",
                ":sk": "QUESTION#"
            },
            ConsistentRead=True
        )
        return response.get("Items", [])
    
    def list_by_category(self, category: str) -> List[Dict[str, Any]]:
        """List all questions in a specific category."""
        all_questions = self.list_all_questions()
        return [q for q in all_questions if q.get("category") == category]
    
    def update_question(
        self,
        question_id: str,
        text: Optional[str] = None,
        category: Optional[str] = None,
        updated_by: str = "admin"
    ) -> Optional[Dict[str, Any]]:
        """
        Update an existing question.
        
        Args:
            question_id: Question ID to update
            text: New text (optional)
            category: New category (optional)
            updated_by: User ID updating it
        
        Returns:
            Updated question item or None if not found
        """
        item = self.get_question(question_id)
        if item is None:
            return None
        
        if text and len(text) > 1000:
            raise ValueError(f"Text exceeds 1000 characters: {len(text)}")
        if category and len(category) > 60:
            raise ValueError(f"Category exceeds 60 characters: {len(category)}")
        
        updated_item = {**item}
        if text:
            updated_item["text"] = text
        if category:
            updated_item["category"] = category
        
        updated_item["version"] = item["version"] + 1
        updated_item["updatedAt"] = self.now_iso()
        updated_item["updatedBy"] = updated_by
        
        try:
            self.table.put_item(
                Item=updated_item,
                ConditionExpression="#version = :version",
                ExpressionAttributeNames={"#version": "version"},
                ExpressionAttributeValues={":version": item["version"]}
            )
            return updated_item
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise ValueError("Version conflict - question was updated by another user")
            raise
    
    def delete_question(self, question_id: str) -> bool:
        """Delete a question from the catalog."""
        try:
            self.table.delete_item(Key={"PK": "CATALOG", "SK": f"QUESTION#{question_id}"})
            return True
        except ClientError:
            return False
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get statistics about the catalog."""
        questions = self.list_all_questions()
        
        categories = {}
        total_chars = 0
        
        for q in questions:
            cat = q.get("category", "Unknown")
            categories[cat] = categories.get(cat, 0) + 1
            total_chars += len(q.get("text", ""))
        
        return {
            "total_questions": len(questions),
            "total_categories": len(categories),
            "categories": categories,
            "avg_chars_per_question": total_chars // len(questions) if questions else 0,
            "oldest_question": min(questions, key=lambda x: x["createdAt"])["createdAt"] if questions else None,
            "newest_question": max(questions, key=lambda x: x["createdAt"])["createdAt"] if questions else None,
        }
    
    def export_to_json(self, filepath: str) -> None:
        """Export all questions to JSON file."""
        questions = self.list_all_questions()
        data = {"questions": questions}
        
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        
        print(f"✅ Exported {len(questions)} questions to {filepath}")
    
    def import_from_json(self, filepath: str, skip_existing: bool = True) -> Dict[str, Any]:
        """
        Import questions from JSON file.
        
        Args:
            filepath: Path to JSON file
            skip_existing: If True, skip questions that already exist
        
        Returns:
            Dict with counts of created, skipped, and failed
        """
        with open(filepath, "r", encoding="utf-8") as f:
            data = json.load(f)
        
        questions = data.get("questions", [])
        result = {"created": 0, "skipped": 0, "failed": 0}
        
        for q in questions:
            try:
                if skip_existing and self.get_question(q["id"]):
                    result["skipped"] += 1
                    continue
                
                self.create_question(
                    text=q["text"],
                    category=q["category"],
                    created_by=q.get("createdBy", "admin"),
                    question_id=q["id"]
                )
                result["created"] += 1
            except Exception as e:
                print(f"❌ Error creating question {q.get('id')}: {str(e)}")
                result["failed"] += 1
        
        return result


def print_question(q: Dict[str, Any]) -> None:
    """Pretty print a question."""
    print(f"\n📝 Question: {q['id']}")
    print(f"   Category: {q['category']}")
    print(f"   Text: {q['text']}")
    print(f"   Version: {q['version']}")
    print(f"   Created: {q['createdAt']} by {q['createdBy']}")
    print(f"   Updated: {q['updatedAt']} by {q['updatedBy']}")


def print_statistics(stats: Dict[str, Any]) -> None:
    """Pretty print statistics."""
    print("\n📊 Catalog Statistics:")
    print(f"   Total Questions: {stats['total_questions']}")
    print(f"   Total Categories: {stats['total_categories']}")
    print(f"   Avg Chars/Question: {stats['avg_chars_per_question']}")
    print(f"   Oldest: {stats['oldest_question']}")
    print(f"   Newest: {stats['newest_question']}")
    print(f"\n   Categories:")
    for cat, count in sorted(stats["categories"].items()):
        print(f"      {cat}: {count}")


if __name__ == "__main__":
    import sys
    
    # Initialize manager
    manager = WeeklyQuestionsManager()
    
    if len(sys.argv) < 2:
        print("Usage: python utils.py <command> [args]")
        print("\nCommands:")
        print("  stats              - Show catalog statistics")
        print("  export <file>      - Export questions to JSON file")
        print("  import <file>      - Import questions from JSON file")
        print("  list               - List all questions")
        print("  get <id>           - Get question by ID")
        print("  create <text> <cat> - Create new question")
        print("  update <id> <text> <cat> - Update question")
        print("  delete <id>        - Delete question")
        sys.exit(1)
    
    command = sys.argv[1]
    
    try:
        if command == "stats":
            stats = manager.get_statistics()
            print_statistics(stats)
        
        elif command == "export":
            if len(sys.argv) < 3:
                print("Usage: python utils.py export <filepath>")
                sys.exit(1)
            manager.export_to_json(sys.argv[2])
        
        elif command == "import":
            if len(sys.argv) < 3:
                print("Usage: python utils.py import <filepath>")
                sys.exit(1)
            result = manager.import_from_json(sys.argv[2])
            print(f"✅ Created: {result['created']}, Skipped: {result['skipped']}, Failed: {result['failed']}")
        
        elif command == "list":
            questions = manager.list_all_questions()
            print(f"\n📚 Total Questions: {len(questions)}\n")
            for q in sorted(questions, key=lambda x: x["category"]):
                print(f"  [{q['category']:20s}] {q['text'][:60]}")
        
        elif command == "get":
            if len(sys.argv) < 3:
                print("Usage: python utils.py get <question_id>")
                sys.exit(1)
            q = manager.get_question(sys.argv[2])
            if q:
                print_question(q)
            else:
                print(f"❌ Question {sys.argv[2]} not found")
        
        elif command == "create":
            if len(sys.argv) < 4:
                print("Usage: python utils.py create <text> <category>")
                sys.exit(1)
            q = manager.create_question(sys.argv[2], sys.argv[3])
            print_question(q)
            print("✅ Question created")
        
        elif command == "update":
            if len(sys.argv) < 4:
                print("Usage: python utils.py update <id> <text> <category>")
                sys.exit(1)
            q = manager.update_question(sys.argv[2], sys.argv[3], sys.argv[4])
            if q:
                print_question(q)
                print("✅ Question updated")
            else:
                print(f"❌ Question {sys.argv[2]} not found")
        
        elif command == "delete":
            if len(sys.argv) < 3:
                print("Usage: python utils.py delete <question_id>")
                sys.exit(1)
            if manager.delete_question(sys.argv[2]):
                print(f"✅ Question {sys.argv[2]} deleted")
            else:
                print(f"❌ Question {sys.argv[2]} not found")
        
        else:
            print(f"❌ Unknown command: {command}")
            sys.exit(1)
    
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        sys.exit(1)
