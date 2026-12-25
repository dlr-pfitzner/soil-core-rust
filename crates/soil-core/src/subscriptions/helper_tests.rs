use crate::Path;
use crate::subscriptions::SubscriptionTree;

#[test]
fn introspection_mutation_and_description_helpers_cover_the_tree() {
    let mut tree = SubscriptionTree::new();
    assert!(tree.is_empty());
    assert_eq!(tree.number_of_nodes(), 1);
    assert!(!tree.has_subscription_rules_in_tree());

    tree.include(&Path::from(["a"]), None);
    tree.exclude(&Path::from(["a", "b"]), Some(2));
    assert!(tree.has_subscription_rules_in_tree());
    assert_eq!(tree.total_number_of_rules(), 2);
    assert_eq!(tree.number_of_nodes(), 3);
    assert_eq!(tree.existing_nodes(&Path::from(["a", "b"])).len(), 3);
    assert!(tree.existing_child("a").unwrap().has_rules());
    assert_eq!(tree.existing_child("a").unwrap().number_of_rules(), 1);
    assert!(!tree.has_rules());

    let description = tree.described("  ");
    assert!(description.iter().any(|line| line.ends_with("rules")));
    assert!(
        description
            .iter()
            .any(|line| line.ends_with("- include(None)"))
    );
    assert!(
        description
            .iter()
            .any(|line| line.ends_with("- exclude(2)"))
    );
    assert!(description.iter().any(|line| line.contains("children")));

    tree.child_mut("c").include_depth(Some(1));
    assert!(tree.existing_child("c").unwrap().has_rules());
    tree.find_or_create_node(&Path::from(["d"]))
        .exclude_depth(None);
    assert!(tree.existing_node(&Path::from(["d"])).unwrap().has_rules());
    tree.delete_all_rules();
    assert!(tree.is_empty());
    assert_eq!(tree.total_number_of_rules(), 0);
    assert_eq!(tree.number_of_nodes(), 1);
}
