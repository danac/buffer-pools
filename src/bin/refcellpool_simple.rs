use std::cell::RefCell;
use std::rc::Rc;

#[derive(Debug)]
struct Node<T> {
    data: T,
    next: Option<Rc<RefCell<Node<T>>>>,
    // Reference count for when this node is borrowed from freelist
    ref_count: usize,
}

#[derive(Debug)]
pub struct FreeList<T> {
    head: Option<Rc<RefCell<Node<T>>>>,
}

// The wrapper that gets returned - now truly just references!
pub struct FreeListNode<T> {
    node: Rc<RefCell<Node<T>>>,
    freelist: Rc<RefCell<FreeList<T>>>,
}

impl<T> Default for FreeList<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> FreeList<T> {
    pub fn new() -> Self {
        FreeList { head: None }
    }

    pub fn push(&mut self, data: T) {
        let new_node = Rc::new(RefCell::new(Node {
            data,
            next: self.head.take(),
            ref_count: 0, // Not borrowed initially
        }));
        self.head = Some(new_node);
    }

    pub fn pop(freelist: Rc<RefCell<FreeList<T>>>) -> Option<FreeListNode<T>> {
        let mut fl = freelist.borrow_mut();
        if let Some(head) = fl.head.take() {
            fl.head = head.borrow().next.clone();
            // Initialize reference count to 1 for the first FreeListNode
            head.borrow_mut().ref_count = 1;
            drop(fl); // Release the borrow early

            Some(FreeListNode {
                node: head,
                freelist,
            })
        } else {
            None
        }
    }
}

impl<T> FreeListNode<T> {
    // Access the data immutably
    pub fn data(&self) -> std::cell::Ref<'_, T> {
        std::cell::Ref::map(self.node.borrow(), |node| &node.data)
    }

    // Access the data mutably
    pub fn data_mut(&self) -> std::cell::RefMut<'_, T> {
        std::cell::RefMut::map(self.node.borrow_mut(), |node| &mut node.data)
    }

    // Get the current reference count
    pub fn ref_count(&self) -> usize {
        self.node.borrow().ref_count
    }
}

impl<T> Clone for FreeListNode<T> {
    fn clone(&self) -> Self {
        // Increment the reference count
        self.node.borrow_mut().ref_count += 1;

        FreeListNode {
            node: self.node.clone(),
            freelist: self.freelist.clone(),
        }
    }
}

impl<T> Drop for FreeListNode<T> {
    fn drop(&mut self) {
        let mut node_ref = self.node.borrow_mut();
        node_ref.ref_count -= 1;

        // If this was the last reference, return to freelist
        if node_ref.ref_count == 0 {
            // Clear the next pointer to break any chains
            node_ref.next = None;

            // Return the node to the freelist
            let mut freelist = self.freelist.borrow_mut();
            node_ref.next = freelist.head.take();
            freelist.head = Some(self.node.clone());
        }
    }
}

// Example usage - now truly allocation-free after setup!
fn main() {
    let freelist = Rc::new(RefCell::new(FreeList::new()));

    // These are the ONLY allocations in the entire program
    freelist.borrow_mut().push(1);
    freelist.borrow_mut().push(2);
    freelist.borrow_mut().push(3);

    println!("Initial freelist: {:?}", freelist);

    // Pop a node - NO allocation, just moving existing data
    let node1 = FreeList::pop(freelist.clone()).unwrap();
    println!("Popped node data: {:?}", *node1.data());
    println!("Reference count: {}", node1.ref_count());

    // Clone the node - NO allocation, just incrementing counter
    let node2 = node1.clone();
    println!("After cloning, reference count: {}", node1.ref_count());

    // Another clone - still no allocation
    let node3 = node1.clone();
    println!("After second clone, reference count: {}", node1.ref_count());

    // Modify data through any reference
    *node1.data_mut() = 42;
    println!("Data via node2: {:?}", *node2.data());
    println!("Data via node3: {:?}", *node3.data());

    // Drop references one by one
    drop(node1);
    println!("After dropping node1, count: {}", node2.ref_count());
    drop(node2);
    println!("After dropping node2, count: {}", node3.ref_count());

    // Last drop returns node to freelist
    drop(node3);
    println!("Freelist after all drops: {:?}", freelist);

    // Pop again - still no allocation!
    let node4 = FreeList::pop(freelist.clone()).unwrap();
    println!("Popped again: {:?}", *node4.data());

    // Demonstrate the allocation-free cycle
    for i in 0..5 {
        let node = FreeList::pop(freelist.clone()).unwrap();
        *node.data_mut() = i * 10;
        let clone = node.clone();
        println!(
            "Iteration {}: data = {:?}, refs = {}",
            i,
            *clone.data(),
            clone.ref_count()
        );
        // Both node and clone dropped here, returning to freelist
    }

    println!("Final freelist: {:?}", freelist);
}
